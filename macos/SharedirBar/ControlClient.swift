import CryptoKit
import Foundation

/// HTTP поверх unix-сокета демона. URLSession unix-сокеты не умеет, поэтому
/// говорим HTTP/1.0 руками: сервер Go отвечает без chunked и закрывает
/// соединение, так что ответ — это всё до EOF.
struct ControlClient {
    enum Failure: Error {
        case notRunning
        case http(Int, String)
        case api(Int, String, String)
        case tooLarge
    }

    /// Лимит тела ответа: статус демона заведомо меньше, всё сверх — мусор.
    static let maxResponseBytes = 1 << 20 // 1 MiB

    let socketPath: String

    func get(_ path: String) throws -> Data {
        try request("GET", path, body: nil).body
    }

    func get<Response: Decodable>(_ path: String, as response: Response.Type) throws -> Response {
        try StatusDecoder.makeDecoder().decode(response, from: request("GET", path, body: nil).body)
    }

    func post(_ path: String, json: [String: String]? = nil) throws {
        let body = try json.map { try JSONSerialization.data(withJSONObject: $0) }
        _ = try request("POST", path, body: body)
    }

    func post<Request: Encodable, Response: Decodable>(
        _ path: String,
        request value: Request,
        response: Response.Type,
        acceptedStatusCodes: Set<Int> = [200],
        timeout: TimeInterval = 5
    ) throws -> Response {
        let body = try JSONEncoder().encode(value)
        let result = try request("POST", path, body: body, acceptedStatusCodes: acceptedStatusCodes, timeout: timeout)
        return try StatusDecoder.makeDecoder().decode(response, from: result.body)
    }

    private struct HTTPResponse {
        let statusCode: Int
        let body: Data
    }

    private struct ErrorEnvelope: Decodable {
        struct Detail: Decodable {
            let code: String
            let message: String
        }
        let error: Detail
    }

    private func request(
        _ method: String,
        _ path: String,
        body: Data?,
        acceptedStatusCodes: Set<Int> = [200],
        timeout: TimeInterval = 5
    ) throws -> HTTPResponse {
        var socketInfo = stat()
        guard lstat(socketPath, &socketInfo) == 0,
              (socketInfo.st_mode & S_IFMT) == S_IFSOCK,
              socketInfo.st_uid == getuid() else { throw Failure.notRunning }

        let fd = socket(AF_UNIX, SOCK_STREAM, 0)
        guard fd >= 0 else { throw Failure.notRunning }
        defer { close(fd) }

        var socketTimeout = timeval(tv_sec: max(1, Int(timeout.rounded(.up))), tv_usec: 0)
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &socketTimeout, socklen_t(MemoryLayout<timeval>.size))
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &socketTimeout, socklen_t(MemoryLayout<timeval>.size))

        var addr = sockaddr_un()
        addr.sun_family = sa_family_t(AF_UNIX)
        let pathBytes = Array(socketPath.utf8)
        guard pathBytes.count < MemoryLayout.size(ofValue: addr.sun_path) else { throw Failure.notRunning }
        withUnsafeMutableBytes(of: &addr.sun_path) { raw in
            raw.copyBytes(from: pathBytes)
            raw[pathBytes.count] = 0
        }
        let connected = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                connect(fd, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard connected == 0 else { throw Failure.notRunning }

        var head = "\(method) \(path) HTTP/1.0\r\nHost: sharedir\r\n"
        if let body {
            head += "Content-Type: application/json\r\nContent-Length: \(body.count)\r\n"
        }
        head += "\r\n"
        var out = Data(head.utf8)
        if let body { out.append(body) }
        // Писать можем частями: продолжаем, пока не уйдёт всё.
        let sentAll = out.withUnsafeBytes { raw -> Bool in
            var offset = 0
            while offset < raw.count {
                let n = send(fd, raw.baseAddress!.advanced(by: offset), raw.count - offset, 0)
                if n <= 0 { return false }
                offset += n
            }
            return true
        }
        guard sentAll else { throw Failure.notRunning }

        var response = Data()
        var buf = [UInt8](repeating: 0, count: 64 * 1024)
        while true {
            let n = recv(fd, &buf, buf.count, 0)
            if n <= 0 { break }
            response.append(buf, count: n)
            if response.count > ControlClient.maxResponseBytes { throw Failure.tooLarge }
        }

        guard let sep = response.range(of: Data("\r\n\r\n".utf8)),
              let statusLine = String(data: response[..<sep.lowerBound], encoding: .utf8)?
                .split(separator: "\r\n").first,
              let code = Int(statusLine.split(separator: " ").dropFirst().first ?? "")
        else { throw Failure.notRunning }
        let payload = Data(response[sep.upperBound...])
        guard acceptedStatusCodes.contains(code) else {
            let msg = String(data: payload, encoding: .utf8)?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            if let envelope = try? JSONDecoder().decode(ErrorEnvelope.self, from: payload) {
                throw Failure.api(code, envelope.error.code, envelope.error.message)
            }
            throw Failure.http(code, msg)
        }
        return HTTPResponse(statusCode: code, body: payload)
    }
}

/// Пути sharedir — те же правила, что в internal/config.
enum SharedirPaths {
    static var home: URL {
        if let h = ProcessInfo.processInfo.environment["SHAREDIR_HOME"], !h.isEmpty {
            return URL(fileURLWithPath: h)
        }
        return FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
            .appendingPathComponent("sharedir")
    }

    static var config: URL { home.appendingPathComponent("config.json") }

    static var log: URL {
        FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent("Library/Logs/sharedir.log")
    }

    /// Unix-сокеты ограничены ~104 байтами.
    /// Таблица Go (config_test.go):
    ///   /Users/alice/.config/sharedir -> /Users/alice/.config/sharedir/ctl.sock
    ///   /tmp/<110 h> -> $TMPDIR/sharedir-<uid>/f99d0153b32f.sock
    static var socket: String {
        let p = home.appendingPathComponent("ctl.sock").path
        if p.utf8.count < 100 { return p }
        let digest = SHA256.hash(data: Data(home.path.utf8))
        let hex = digest.prefix(6).map { String(format: "%02x", $0) }.joined()
        let tempDir = ProcessInfo.processInfo.environment["TMPDIR"] ?? "/tmp"
        return URL(fileURLWithPath: tempDir)
            .appendingPathComponent("sharedir-\(getuid())", isDirectory: true)
            .appendingPathComponent("\(hex).sock").path
    }
}
