import AppKit
import Foundation
import ServiceManagement

// MARK: - Локальные функции истории и массовых изменений

struct HistorySummary: Decodable, Equatable {
    let generation: Int64?
    let versions: Int?
    let logicalBytes: Int64?
    let limitBytes: Int64?
    let freeBytes: Int64?
    let reserveBytes: Int64?
    let blocked: Bool?
    let reasonCode: String?
    let reason: String?
}

struct HistoryVersion: Decodable, Equatable, Identifiable {
    let id: String
    let name: String
    let event: String
    let createdAt: Date
    let size: Int64
    let protected: Bool
    let hasSnapshot: Bool
    let changed: Bool
}
extension HistoryVersion {
    var isActionable: Bool {
        guard !name.isEmpty, size >= 0, event == "deleted" || event == "replaced",
              id.utf8.count == 32 else { return false }
        return id.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
    }
}

struct HistoryPage: Decodable, Equatable {
    let generation: Int64
    let entries: [HistoryVersion]
    let nextCursor: String
}

struct HistoryRestoreRequest: Encodable, Equatable {
    let generation: Int64
    let id: String
    let variant: String
}

struct HistoryDeleteRequest: Encodable, Equatable {
    let generation: Int64
    let id: String
    let confirm: Bool
}

struct HistoryRestoreResponse: Decodable, Equatable {
    let name: String
}

struct HistoryDeleteResponse: Decodable, Equatable {
    let deleted: Bool
}

struct MassChangeStatus: Decodable, Equatable {
    let direction: String?
    let peerId: String?
    let peerName: String?
    let state: String?
    let deleteCount: Int?
    let replaceCount: Int?
    let baselineFiles: Int?
    let deleteExamples: [String]?
    let replaceExamples: [String]?
    let token: String?
    let reasonCode: String?
    let reason: String?

    var canDecide: Bool {
        guard state == "awaiting_decision",
              let token, !token.isEmpty,
              let deleteCount, deleteCount >= 0,
              let replaceCount, replaceCount >= 0,
              let baselineFiles, baselineFiles >= 0 else { return false }
        if direction == "outbound" { return peerId == nil || peerId?.isEmpty == true }
        return direction == "inbound" && peerId?.isEmpty == false
    }
}

struct MassChangeDecisionRequest: Encodable, Equatable {
    let direction: String
    let peerId: String?
    let decision: String
    let token: String

    enum CodingKeys: String, CodingKey {
        case direction, decision, token
        case peerId = "peer_id"
    }
}

struct MassChangeDecisionAccepted: Decodable, Equatable {
    let requestId: String
    let state: String
}

struct MassChangeDecisionResult: Decodable, Equatable {
    let requestId: String
    let state: String
    let errorCode: String?
}

struct MassChangeConfirmation: Equatable {
    let daemonID: String
    let displayed: MassChangeStatus
    let decision: String
}

enum HistoryConfirmation: Equatable {
    case restore(HistoryVersion, daemonID: String, generation: Int64, variant: String?)
    case delete(HistoryVersion, daemonID: String, generation: Int64)

    var daemonID: String {
        switch self {
        case .restore(_, let daemonID, _, _), .delete(_, let daemonID, _):
            return daemonID
        }
    }
}

// MARK: - Статус демона (зеркало app.Status)

struct DaemonStatus: Decodable, Equatable {
    var running: Bool
    var id: String = ""
    var name: String = ""
    var folder: String = ""
    var files: Int = 0
    var bytes: Int64 = 0
    var paused: Bool = false
    var syncing: Bool = false
    var peers: [Peer] = []
    var candidates: [Candidate] = []
    var kinds: [Kind] = []
    var days: [Day] = []
    var recent: [Event] = []
    var folderError: FolderError?
    var scanError: ScanError?
    var history: HistorySummary?
    var massChange: MassChangeStatus?

    struct FolderError: Decodable, Equatable {
        var code: String
        var message: String
        var token: String
    }

    struct ScanError: Decodable, Equatable {
        var message: String
        var path: String?
        var time: Date?
    }

    struct Peer: Decodable, Equatable, Identifiable {
        var id: String
        var name: String
        var connected: Bool
        var syncing: Bool
        var addr: String?
        var state: String
        var errorCode: String?
        var errorMessage: String?
        var expectedProtocol: Int?
        var receivedProtocol: String?
        var failed: Int?
        var lastSync: Date?
        var progress: Progress?
    }

    struct Progress: Decodable, Equatable {
        var files: Int
        var doneFiles: Int
        var bytes: Int64
        var doneBytes: Int64
    }

    struct Candidate: Decodable, Equatable, Identifiable {
        var id: String
        var name: String?
        var addr: String?
        var source: String
    }

    /// Объём папки по типу файлов; label — код (video, images, docs, audio, archive, code, other).
    struct Kind: Decodable, Equatable, Identifiable {
        var label: String
        var bytes: Int64
        var id: String { label }
    }

    /// Передано за день; date — «2006-01-02» по локальному времени демона.
    struct Day: Decodable, Equatable, Identifiable {
        var date: String
        var received: Int64
        var sent: Int64
        var id: String { date }
        var total: Int64 { received + sent }

        enum CodingKeys: String, CodingKey { case date, received = "in", sent = "out" }
    }

    /// Событие ленты: kind — in, out, deleted, conflict. id — «время|вид|имя»,
    /// но события одного пира в одну секунду дают коллизию, поэтому при
    /// декодировании повторам добавляется суффикс (disambiguateIDs).
    struct Event: Decodable, Equatable, Identifiable {
        var time: Date
        var kind: String
        var name: String
        var peer: String
        var size: Int64?
        var id: String

        init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            time = try c.decode(Date.self, forKey: .time)
            kind = try c.decode(String.self, forKey: .kind)
            name = try c.decode(String.self, forKey: .name)
            peer = try c.decode(String.self, forKey: .peer)
            size = try c.decodeIfPresent(Int64.self, forKey: .size)
            id = "\(time.timeIntervalSince1970)|\(kind)|\(name)"
        }

        /// Повторяющимся событиям (один пир, одна секунда) — суффикс #N,
        /// чтобы строки ленты не склеивались в ForEach. Детерминированно:
        /// повторный декод того же статуса даёт те же id.
        static func disambiguateIDs(_ events: [Event]) -> [Event] {
            var seen: [String: Int] = [:]
            return events.map { ev in
                guard let n = seen[ev.id] else {
                    seen[ev.id] = 1
                    return ev
                }
                seen[ev.id] = n + 1
                var dup = ev
                dup.id = "\(ev.id)#\(n + 1)"
                return dup
            }
        }

        enum CodingKeys: String, CodingKey { case time, kind, name, peer, size }
    }

    enum CodingKeys: String, CodingKey {
        case running, id, name, folder, files, bytes, paused, syncing, peers, candidates, kinds, days, recent
        case folderError, scanError, history, massChange
    }

    init(running: Bool) { self.running = running }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        running = try c.decode(Bool.self, forKey: .running)
        id = try c.decodeIfPresent(String.self, forKey: .id) ?? ""
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? ""
        folder = try c.decodeIfPresent(String.self, forKey: .folder) ?? ""
        files = try c.decodeIfPresent(Int.self, forKey: .files) ?? 0
        bytes = try c.decodeIfPresent(Int64.self, forKey: .bytes) ?? 0
        paused = try c.decodeIfPresent(Bool.self, forKey: .paused) ?? false
        syncing = try c.decodeIfPresent(Bool.self, forKey: .syncing) ?? false
        peers = try c.decodeIfPresent([Peer].self, forKey: .peers) ?? []
        candidates = try c.decodeIfPresent([Candidate].self, forKey: .candidates) ?? []
        kinds = try c.decodeIfPresent([Kind].self, forKey: .kinds) ?? []
        days = try c.decodeIfPresent([Day].self, forKey: .days) ?? []
        recent = Event.disambiguateIDs(try c.decodeIfPresent([Event].self, forKey: .recent) ?? [])
        folderError = try c.decodeIfPresent(FolderError.self, forKey: .folderError)
        scanError = try c.decodeIfPresent(ScanError.self, forKey: .scanError)
        history = try c.decodeIfPresent(HistorySummary.self, forKey: .history)
        massChange = try c.decodeIfPresent(MassChangeStatus.self, forKey: .massChange)
    }
}

extension DaemonStatus.Peer {
    /// Коды состояний демона (app.State*).
    var isIncompatible: Bool { state == "incompatible" || errorCode == "protocol_incompatible" }
    var isPaused: Bool { state == "paused" || state == "peer_paused" }
    var isSynced: Bool { state == "synced" }
    /// Демон отклонил индекс пира и повторит запрос сам (07-14D).
    var isInvalidPeerIndex: Bool { state == "retry" && errorCode == "invalid_peer_index" }
}

extension DaemonStatus.Progress {
    var fraction: Double { bytes > 0 ? min(1, Double(doneBytes) / Double(bytes)) : 0 }
    var leftBytes: Int64 { max(0, bytes - doneBytes) }
    var leftFiles: Int { max(0, files - doneFiles) }
}

/// Вкладки меню.
enum MenuTab: String {
    case devices, activity, history
}

/// Итоговое состояние для иконки и заголовка.
enum Phase: Equatable {
    case setup        // конфига нет — нужно выбрать папку
    case starting     // демон запускается
    case notRunning   // демон не отвечает
    case paused
    case incompatible
    case syncing
    case synced
    case offline      // пиры есть, но никто не на связи
    case noPeers
}

// MARK: - Store

enum StatusDecoder {
    static let shared = makeDecoder()

    static func makeDecoder() -> JSONDecoder {
        let d = JSONDecoder()
        d.keyDecodingStrategy = .convertFromSnakeCase
        let precise = ISO8601DateFormatter()
        precise.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        let plain = ISO8601DateFormatter()
        d.dateDecodingStrategy = .custom { dec in
            let s = try dec.singleValueContainer().decode(String.self)
            if let date = precise.date(from: s) ?? plain.date(from: s) { return date }
            throw DecodingError.dataCorrupted(.init(codingPath: dec.codingPath, debugDescription: "date \(s)"))
        }
        return d
    }
}

/// UI-independent rules shared by the menu and the standalone status tests.
enum StatusLogic {
    static func decode(_ data: Data) throws -> DaemonStatus {
        try StatusDecoder.shared.decode(DaemonStatus.self, from: data)
    }

    static func phase(for status: DaemonStatus, hasConfig: Bool, daemonStarting: Bool) -> Phase {
        if status.folderError != nil { return .notRunning }
        guard hasConfig else { return .setup }
        guard status.running else { return daemonStarting ? .starting : .notRunning }
        if status.paused { return .paused }
        if status.peers.contains(where: \.isIncompatible) { return .incompatible }
        if status.peers.isEmpty { return .noPeers }
        if status.syncing { return .syncing }
        if status.peers.contains(where: \.connected) { return .synced }
        return .offline
    }

    static func headlineKey(for status: DaemonStatus) -> String? {
        status.folderError == nil ? nil : "Folder sync stopped"
    }

    static func confirmation(action: FolderAction, status: DaemonStatus) -> FolderConfirmation? {
        guard let error = status.folderError else { return nil }
        return FolderConfirmation(action: action, token: error.token, code: error.code)
    }

    static func confirmationErrorKey(statusCode: Int) -> String? {
        statusCode == 409 ? "Folder state changed. Review the latest status and confirm again." : nil
    }
    static func canConfirmMassChange(_ displayed: MassChangeStatus, current: MassChangeStatus?) -> Bool {
        displayed.canDecide && current == displayed
    }

    static func isCurrentStatusResponse(_ responseSequence: Int, currentSequence: Int) -> Bool {
        responseSequence == currentSequence
    }

    static func historyFeedbackMatches(daemonID: String, generation: Int64, current: DaemonStatus) -> Bool {
        current.running && current.id == daemonID && current.history?.generation == generation
    }

    static func shouldClearMassChangeNotice(oldToken: String?, newToken: String?) -> Bool {
        guard let newToken else { return false }
        return newToken != oldToken
    }

    static func historyActionPreflightMatches(
        freshStatus: DaemonStatus?,
        daemonID: String,
        generation: Int64,
        entry: HistoryVersion,
        entries: [HistoryVersion]
    ) -> Bool {
        guard let freshStatus, freshStatus.running, !daemonID.isEmpty,
              freshStatus.id == daemonID, freshStatus.history?.generation == generation,
              generation >= 0, entry.isActionable, entries.contains(entry) else { return false }
        return true
    }

    static func massChangePreflightMatches(
        freshStatus: DaemonStatus?,
        daemonID: String,
        displayed: MassChangeStatus
    ) -> Bool {
        guard let freshStatus, freshStatus.running, !daemonID.isEmpty,
              freshStatus.id == daemonID else { return false }
        return canConfirmMassChange(displayed, current: freshStatus.massChange)
    }

    static func massDecisionResultMatches(
        _ result: MassChangeDecisionResult,
        requestID: String,
        decision: String
    ) -> Bool {
        guard result.requestId == requestID else { return false }
        return (decision == "approve" && result.state == "approved")
            || (decision == "decline" && result.state == "declined")
    }

    static func historyPath(generation: Int64, cursor: String?, name: String?) -> String? {
        var components = URLComponents()
        components.path = "/history"
        var query = [URLQueryItem(name: "generation", value: String(generation)),
                     URLQueryItem(name: "limit", value: "50")]
        if let cursor, !cursor.isEmpty { query.append(URLQueryItem(name: "cursor", value: cursor)) }
        if let name { query.append(URLQueryItem(name: "name", value: name)) }
        components.queryItems = query
        guard let encodedQuery = components.percentEncodedQuery?.replacingOccurrences(of: "+", with: "%2B") else {
            return nil
        }
        return "\(components.path)?\(encodedQuery)"
    }

    static func historyGenerationMatches(displayed: Int64?, current: Int64?) -> Bool {
        guard let displayed, let current else { return false }
        return displayed >= 0 && current == displayed
    }
    static func historyReadingsUnavailable(_ history: HistorySummary?) -> Bool {
        guard let history, history.blocked == true else { return false }
        return history.reasonCode == "history_unavailable" || history.reasonCode == "history_collision"
    }


    static func massChangeStateKey(_ state: String?) -> String {
        switch state {
        case "awaiting_decision": return "Review this exact change set"
        case "approval_requested": return "Checking the decision with the daemon…"
        case "approved_waiting_root_confirmation": return "Waiting for separate root confirmation"
        case "applying": return "Applying the approved exact set…"
        case "declined": return "Declined. This exact set remains blocked until changed and rescanned."
        case "stale": return "Candidate changed. Review the latest status and decide again."
        case "interrupted_apply": return "An apply was interrupted. Review the new status before deciding again."
        case "waiting_for_history": return "Waiting for history retention"
        default: return "Mass-change state unavailable"
        }
    }

    static func controlErrorKey(code: String) -> String? {
        switch code {
        case "history_stale", "mass_change_stale":
            return "Candidate changed. Review the latest status and decide again."
        case "history_invalid", "mass_change_invalid":
            return "The daemon rejected this request. Refresh status and try again only after reviewing it."
        case "threshold_exceeded":
            return "This snapshot exceeds the mass-change safety threshold."
        case "history_capacity":
            return "History cannot reserve the required version. No change was applied."
        case "history_path_limit":
            return "This path has reached its history limit."
        case "history_free_floor":
            return "Free space is below the history reserve."
        case "history_collision":
            return "History is blocked by a reserved directory ownership conflict."
        case "history_unavailable":
            return "History is unavailable."
        case "mass_change_busy":
            return "Another change set is active. This set remains queued."
        case "mass_change_peer_unavailable":
            return "The peer is unavailable. No decision was consumed."
        case "mass_change_persistence":
            return "The decision could not be saved. No success was reported."
        case "mass_change_root_blocked":
            return "Root confirmation is still required separately."
        case "mass_change_pending":
            return "The decision is still pending. It has not been confirmed."
        case "mass_change_conflict":
            return "A different decision is already pending for this change set."
        case "mass_change_declined":
            return "This exact change set was declined and remains blocked."
        default:
            return nil
        }
    }

    static func historyReasonKey(_ code: String?) -> String? {
        guard let code else { return nil }
        return controlErrorKey(code: code)
    }

    /// Предупреждение об ошибке сканирования: это не блок папки — просто
    /// строчка в меню, что локальные изменения не уходят, пока она не устранится.
    static func scanErrorText(for status: DaemonStatus) -> String? {
        guard status.running, let error = status.scanError else { return nil }
        var detail = error.message
        if let path = error.path, !path.isEmpty {
            detail += (detail.isEmpty ? "" : " · ") + path
        }
        return detail.isEmpty ? L("Scan error") : L("Scan error: %@", detail)
    }

    /// Строка состояния устройства в меню. Причина повтора берётся из кода
    /// ошибки: текст демона и имена файлов пользователю не показываем.
    /// Несовместимость и пауза проверяются раньше состояния retry.
    static func peerStatusText(
        _ peer: DaemonStatus.Peer,
        progress: DaemonStatus.Progress?,
        speed: Double?
    ) -> String {
        if peer.isIncompatible { return L("Update the other machine to the same sharedir version") }
        if let p = peer.progress {
            var text = L("Receiving %d of %d · %@ left", p.doneFiles, p.files, Format.bytes(p.leftBytes))
            if let v = speed, v >= 1000 { text += " · " + Format.speed(v) }
            return text
        }
        if peer.isPaused, let p = progress {
            return L("Paused · %@, %@ left", Format.files(p.leftFiles), Format.bytes(p.leftBytes))
        }
        switch peer.state {
        case "synced":
            return peer.lastSync.map { L("Up to date · %@", Format.ago($0)) } ?? L("Up to date")
        case "offline", "not_found":
            return peer.lastSync.map { L("Offline · last seen %@", Format.ago($0)) } ?? L("Offline")
        case "searching": return L("Looking for device…")
        case "syncing": return L("Syncing…")
        case "retry":
            if peer.isInvalidPeerIndex {
                return L("Invalid file index. Retrying automatically.")
            }
            return L("%d files failed, retrying", peer.failed ?? 0)
        case "paused": return L("Paused")
        case "peer_paused": return L("Paused on that device")
        default: return peer.state
        }
    }
}

/// Политика респауна демона: экспоненциальный backoff между спавнами
/// (5 с → удвоение до 60 с) и отказ после серии подряд неудачных спавнов.
/// Сброс — при первом успешном опросе или действии пользователя.
struct SpawnPolicy: Equatable {
    static let minInterval: TimeInterval = 5
    static let maxInterval: TimeInterval = 60
    static let maxFailedSpawns = 5

    private(set) var failedSpawns = 0
    private(set) var interval: TimeInterval = SpawnPolicy.minInterval
    private(set) var gaveUp = false

    /// Спавн умер, не ответив: первый сбой оставляет окно 5 с, дальше — удвоение.
    mutating func noteSpawnFailure() {
        failedSpawns += 1
        if failedSpawns > 1 { interval = min(SpawnPolicy.maxInterval, interval * 2) }
        if failedSpawns >= SpawnPolicy.maxFailedSpawns { gaveUp = true }
    }

    mutating func reset() {
        failedSpawns = 0
        interval = SpawnPolicy.minInterval
        gaveUp = false
    }
}


@MainActor
final class Store: ObservableObject {
    @Published private(set) var status = DaemonStatus(running: false)
    @Published private(set) var phase: Phase = .starting
    @Published var lastError: String?
    @Published var pairing: String? // кандидат, для которого открыта сверка ID
    @Published var historyFilter = ""
    @Published private(set) var historyEntries: [HistoryVersion] = []
    @Published private(set) var selectedHistoryID: String?
    @Published private(set) var historyDisplayedGeneration: Int64?
    @Published private(set) var historyNextCursor: String?
    @Published private(set) var historyLoading = false
    @Published private(set) var historyError: String?
    @Published private(set) var historyRestoreName: String?
    @Published var historyConfirmation: HistoryConfirmation?
    @Published var massChangeConfirmation: MassChangeConfirmation?
    @Published private(set) var massChangePending = false
    @Published private(set) var massChangeNotice: String?
    @Published var folderConfirmation: FolderConfirmation?
    @Published private(set) var launchAtLogin = false
    @Published var tab: MenuTab = MenuTab(rawValue: UserDefaults.standard.string(forKey: "tab") ?? "") ?? .devices {
        didSet {
            if manageDaemon { UserDefaults.standard.set(tab.rawValue, forKey: "tab") }
            if tab == .history {
                loadHistory(reset: true)
            } else {
                cancelHistoryLoad()
            }
        }
    }
    /// Скорость приёма по пирам, байт/с (сглаженная).
    @Published private(set) var speeds: [String: Double] = [:]
    /// Последний известный прогресс пира: на паузе демон прогресс не отдаёт,
    /// а полоска должна остаться там, где передача остановилась.
    @Published private(set) var heldProgress: [String: DaemonStatus.Progress] = [:]

    private var samples: [String: (bytes: Int64, at: Date)] = [:]

    private let client = ControlClient(socketPath: SharedirPaths.socket)
    private var child: Process?
    private var lastSpawn = Date.distantPast
    private var pollTask: Task<Void, Never>?
    private var statusRequestSequence = 0
    /// false — не управлять демоном (отладочный рендер Snapshot):
    /// poll только читает статус, спавнить ничего не пытаемся.
    private let manageDaemon: Bool
    /// Подряд неудачных опросов: живой child при первых неудачах считаем
    /// «отвечает медленно», а не «упал».
    private var consecutiveFailures = 0
    /// Последний спавн, не подтверждённый ответом демона.
    private var spawnPending = false
    /// Backoff и лимит неудачных спавнов.
    private var spawnPolicy = SpawnPolicy()
    /// Сдались поднимать демон — показываем ошибку до действия пользователя.
    private var daemonStartFailed = false
    private var historyLoadTask: Task<Void, Never>?
    private var historyActionTask: Task<Void, Never>?
    private var massChangeTask: Task<Void, Never>?
    private var historyRequestSequence = 0
    private var historyActionSequence = 0
    private var massChangeTaskSequence = 0
    private var historySubmittedFilter: String?
    @Published private(set) var historyActionInFlight = false

    init(manageDaemon: Bool = true) {
        self.manageDaemon = manageDaemon
        if manageDaemon {
            launchAtLogin = SMAppService.mainApp.status == .enabled
            pollTask = Task { [weak self] in
                while !Task.isCancelled {
                    await self?.poll()
                    try? await Task.sleep(for: .seconds(1.5))
                }
            }
        }
        NotificationCenter.default.addObserver(forName: NSApplication.willTerminateNotification, object: nil, queue: .main) { [weak self] _ in
            MainActor.assumeIsolated { self?.child?.terminate() }
        }
    }

    var configExists: Bool { FileManager.default.fileExists(atPath: SharedirPaths.config.path) }

    // MARK: Опрос

    private func fetchDaemonStatus() async -> (sequence: Int, result: Result<DaemonStatus, Error>) {
        statusRequestSequence += 1
        let sequence = statusRequestSequence
        let client = self.client
        let result: Result<DaemonStatus, Error> = await Task.detached {
            do {
                let data = try client.get("/status")
                return .success(try StatusLogic.decode(data))
            } catch {
                return .failure(error)
            }
        }.value
        return (sequence, result)
    }

    private func acceptSuccessfulStatus(_ st: DaemonStatus) {
        consecutiveFailures = 0
        spawnPending = false
        spawnPolicy.reset()
        if daemonStartFailed {
            daemonStartFailed = false
            lastError = nil
        }
        track(st)
        updateStatus(st)
        let p = computePhase()
        if p != phase { phase = p }
    }

    /// Explicit action preflights use this result, never the last status retained after poll failure.
    private func fetchFreshStatus() async -> (status: DaemonStatus?, sequence: Int) {
        let response = await fetchDaemonStatus()
        guard StatusLogic.isCurrentStatusResponse(response.sequence, currentSequence: statusRequestSequence),
              case .success(let st) = response.result else {
            return (nil, response.sequence)
        }
        acceptSuccessfulStatus(st)
        return (st, response.sequence)
    }

    func poll() async {
        let response = await fetchDaemonStatus()
        guard StatusLogic.isCurrentStatusResponse(response.sequence, currentSequence: statusRequestSequence) else { return }

        switch response.result {
        case .success(let st):
            acceptSuccessfulStatus(st)
        case .failure:
            consecutiveFailures += 1
            if child?.isRunning == true {
                // Child жив, но не отвечает: прошлое состояние держим, но действия всё равно требуют свежий ответ.
                if consecutiveFailures > 2 { updateStatus(DaemonStatus(running: false)) }
            } else {
                if spawnPending {
                    spawnPending = false
                    noteSpawnFailure()
                }
                updateStatus(DaemonStatus(running: false))
                if manageDaemon, configExists { startDaemonIfNeeded() }
            }
            let p = computePhase()
            if p != phase { phase = p }
        }
    }

    private func updateStatus(_ st: DaemonStatus) {
        let oldID = status.id
        let oldGeneration = status.history?.generation
        let oldMassToken = status.massChange?.token
        let daemonChanged = oldID != st.id && (!oldID.isEmpty || !st.id.isEmpty)
        let historyChanged = daemonChanged || oldGeneration != st.history?.generation
        let massDecisionUnavailable = !st.running && massChangeTask != nil
        status = st

        if daemonChanged || massDecisionUnavailable {
            let wasPending = massChangePending
            massChangeTaskSequence += 1
            massChangeTask?.cancel()
            massChangeTask = nil
            massChangePending = false
            massChangeConfirmation = nil
            massChangeNotice = wasPending
                ? L("The daemon changed or became unavailable. The decision result is unknown; review the latest status.")
                : nil
        } else {
            if let confirmation = massChangeConfirmation, confirmation.displayed != st.massChange {
                massChangeConfirmation = nil
            }
            if !massChangePending,
               StatusLogic.shouldClearMassChangeNotice(oldToken: oldMassToken, newToken: st.massChange?.token) {
                massChangeNotice = nil
            }
        }

        if historyChanged {
            cancelHistoryLoad()
            historyActionSequence += 1
            historyActionTask?.cancel()
            historyActionTask = nil
            historyActionInFlight = false
            historyEntries = []
            selectedHistoryID = nil
            historyDisplayedGeneration = st.history?.generation
            historySubmittedFilter = nil
            historyNextCursor = nil
            historyError = nil
            historyRestoreName = nil
            historyConfirmation = nil
            if tab == .history { loadHistory(reset: true) }
        }
    }

    /// Для отладочного рендера: статус из файла вместо демона.
    func inject(_ st: DaemonStatus) {
        pollTask?.cancel()
        statusRequestSequence += 1
        cancelHistoryLoad()
        historyActionSequence += 1
        historyActionTask?.cancel()
        historyActionTask = nil
        historyActionInFlight = false
        massChangeTaskSequence += 1
        massChangeTask?.cancel()
        massChangeTask = nil
        massChangePending = false
        massChangeConfirmation = nil
        track(st)
        updateStatus(st)
        phase = computePhase()
    }

    /// Скорость и удержанный прогресс по свежему статусу.
    private func track(_ st: DaemonStatus) {
        let now = Date()
        var speeds = self.speeds, held = heldProgress
        for peer in st.peers {
            if let p = peer.progress {
                held[peer.id] = p
                if let prev = samples[peer.id], p.doneBytes >= prev.bytes {
                    let dt = now.timeIntervalSince(prev.at)
                    if dt > 0.2 {
                        let v = Double(p.doneBytes - prev.bytes) / dt
                        // Экспоненциальное сглаживание, чтобы цифра не прыгала.
                        speeds[peer.id] = speeds[peer.id].map { $0 * 0.6 + v * 0.4 } ?? v
                    }
                }
                samples[peer.id] = (p.doneBytes, now)
            } else {
                samples[peer.id] = nil
                speeds[peer.id] = nil
                if !peer.isPaused { held[peer.id] = nil }
            }
        }
        let ids = Set(st.peers.map(\.id))
        held = held.filter { ids.contains($0.key) }
        if speeds != self.speeds { self.speeds = speeds }
        if held != heldProgress { heldProgress = held }
    }

    /// Прогресс пира для полоски: текущий или удержанный на паузе.
    func progress(for peer: DaemonStatus.Peer) -> DaemonStatus.Progress? {
        peer.progress ?? (peer.isPaused ? heldProgress[peer.id] : nil)
    }

    /// Сумма прогресса по всем пирам — для общей полоски и иконки.
    var totalProgress: DaemonStatus.Progress? {
        let all = status.peers.compactMap { progress(for: $0) }
        guard !all.isEmpty else { return nil }
        return all.reduce(DaemonStatus.Progress(files: 0, doneFiles: 0, bytes: 0, doneBytes: 0)) {
            .init(files: $0.files + $1.files, doneFiles: $0.doneFiles + $1.doneFiles,
                  bytes: $0.bytes + $1.bytes, doneBytes: $0.doneBytes + $1.doneBytes)
        }
    }

    private func computePhase() -> Phase {
        StatusLogic.phase(for: status, hasConfig: configExists, daemonStarting: child?.isRunning == true)
    }

    // MARK: Демон

    /// Путь к sharedir: сначала встроенный в бандл, затем ~/.local/bin.
    private var daemonBinary: URL? {
        if let url = Bundle.main.url(forAuxiliaryExecutable: "sharedir") { return url }
        let local = FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".local/bin/sharedir")
        return FileManager.default.isExecutableFile(atPath: local.path) ? local : nil
    }

    /// Поднимает демон, если он не отвечает и не запущен через launchd.
    /// Между спавнами — экспоненциальный backoff; после серии подряд
    /// неудачных спавнов перестаём пробовать до перезапуска приложения
    /// или действия пользователя (force).
    func startDaemonIfNeeded(force: Bool = false) {
        if child?.isRunning == true { return }
        if force {
            // Действие пользователя: пробуем заново без ограничений.
            spawnPolicy.reset()
            if daemonStartFailed {
                daemonStartFailed = false
                lastError = nil
            }
        }
        guard !spawnPolicy.gaveUp else { return }
        guard force || Date().timeIntervalSince(lastSpawn) > spawnPolicy.interval, let bin = daemonBinary else { return }
        lastSpawn = Date()
        let p = Process()
        p.executableURL = bin
        p.arguments = ["run"]
        // Журнал не усекаем: файл создаём только если его нет, дальше
        // открываем на запись и переносим позицию в конец.
        if !FileManager.default.fileExists(atPath: SharedirPaths.log.path) {
            FileManager.default.createFile(atPath: SharedirPaths.log.path, contents: nil)
        }
        if let log = try? FileHandle(forWritingTo: SharedirPaths.log) {
            log.seekToEndOfFile()
            p.standardOutput = log
            p.standardError = log
        }
        do {
            try p.run()
            child = p
            spawnPending = true
        } catch {
            lastError = L("Couldn’t start the daemon: %@", error.localizedDescription)
            noteSpawnFailure()
        }
    }

    /// Спавн не удался или умер, не ответив: растим backoff, после серии
    /// подряд — сдаёмся и показываем ошибку.
    private func noteSpawnFailure() {
        spawnPolicy.noteSpawnFailure()
        if spawnPolicy.gaveUp, !daemonStartFailed {
            daemonStartFailed = true
            lastError = L("The daemon is not starting. Details are in the log.")
        }
    }

    /// CLI-команда (init, …) — только в фоне: MainActor ждать выхода процесса
    /// не должен, а оба стандартных потока читаем (drain), иначе заполненный
    /// pipe (~64 KiB) заблокирует процесс на записи.
    private func runCLI(_ args: [String]) async throws {
        guard let bin = daemonBinary else { throw ControlClient.Failure.notRunning }
        try await Task.detached(priority: .userInitiated) {
            let p = Process()
            p.executableURL = bin
            p.arguments = args
            let out = Pipe(), err = Pipe()
            p.standardOutput = out
            p.standardError = err
            let drainOut = Task.detached { out.fileHandleForReading.readDataToEndOfFile() }
            let drainErr = Task.detached { err.fileHandleForReading.readDataToEndOfFile() }
            try p.run()
            p.waitUntilExit()
            let stderrData = await drainErr.value
            _ = await drainOut.value
            if p.terminationStatus != 0 {
                let msg = String(data: stderrData, encoding: .utf8) ?? ""
                throw ControlClient.Failure.http(Int(p.terminationStatus), msg.replacingOccurrences(of: "sharedir: ", with: "").trimmingCharacters(in: .whitespacesAndNewlines))
            }
        }.value
    }

    // MARK: История

    func loadHistory(reset: Bool = false, preserveFeedback: Bool = false) {
        guard manageDaemon, tab == .history, !historyActionInFlight else { return }
        if reset {
            cancelHistoryLoad()
            historyDisplayedGeneration = status.history?.generation
            historySubmittedFilter = historyFilter.isEmpty ? nil : historyFilter
            historyEntries = []
            selectedHistoryID = nil
            historyNextCursor = nil
            if !preserveFeedback {
                historyError = nil
                historyRestoreName = nil
            }
        } else if historyLoading {
            return
        }

        guard let generation = historyDisplayedGeneration, generation >= 0,
              StatusLogic.historyGenerationMatches(displayed: generation, current: status.history?.generation) else {
            historyError = L("History is not available on this daemon.")
            return
        }
        let cursor = reset ? nil : historyNextCursor
        guard reset || cursor?.isEmpty == false else { return }
        guard let path = StatusLogic.historyPath(generation: generation, cursor: cursor, name: historySubmittedFilter) else {
            historyError = L("Could not build the history request.")
            return
        }

        historyRequestSequence += 1
        let sequence = historyRequestSequence
        let client = self.client
        historyLoading = true
        historyError = nil
        historyLoadTask = Task { [weak self] in
            let result: Result<HistoryPage, Error> = await Task.detached {
                do { return .success(try client.get(path, as: HistoryPage.self)) }
                catch { return .failure(error) }
            }.value

            guard let self, !Task.isCancelled, self.historyRequestSequence == sequence else { return }
            self.historyLoading = false
            self.historyLoadTask = nil
            switch result {
            case .success(let page):
                guard page.generation == generation,
                      StatusLogic.historyGenerationMatches(displayed: generation, current: self.status.history?.generation) else {
                    self.historyError = L("History changed. Refresh the list before choosing a version.")
                    Task { await self.poll() }
                    return
                }
                if reset {
                    self.historyEntries = page.entries
                } else {
                    var seen = Set(self.historyEntries.map(\.id))
                    self.historyEntries.append(contentsOf: page.entries.filter { seen.insert($0.id).inserted })
                }
                self.historyNextCursor = page.nextCursor.isEmpty ? nil : page.nextCursor

            case .failure(let error):
                self.historyError = self.localizedControlError(error)
            }
        }
    }

    func loadHistoryIfNeeded() {
        guard historyEntries.isEmpty && !historyLoading else { return }
        loadHistory(reset: true)
    }
    /// Snapshot-only fixture injection. It cannot run on the managed app path or perform actions.
    func injectHistoryPageForSnapshot(_ page: HistoryPage, selectedID: String? = nil) {
        guard !manageDaemon, page.generation == status.history?.generation else { return }
        cancelHistoryLoad()
        historyDisplayedGeneration = page.generation
        historySubmittedFilter = nil
        historyEntries = page.entries
        selectedHistoryID = page.entries.first(where: { $0.id == selectedID && $0.isActionable })?.id
        historyNextCursor = page.nextCursor.isEmpty ? nil : page.nextCursor
        historyError = nil
    }

    func loadMoreHistory() {
        loadHistory(reset: false)
    }

    func selectHistoryVersion(_ entry: HistoryVersion) {
        guard entry.isActionable, historyEntries.contains(entry),
              StatusLogic.historyGenerationMatches(displayed: historyDisplayedGeneration, current: status.history?.generation) else {
            historyError = L("History changed. Refresh the list before choosing a version.")
            return
        }
        selectedHistoryID = entry.id
        historyRestoreName = nil
    }

    func requestHistoryRestore(_ entry: HistoryVersion) {
        requestHistoryConfirmation(entry, delete: false)
    }

    func requestHistoryDelete(_ entry: HistoryVersion) {
        requestHistoryConfirmation(entry, delete: true)
    }

    private func requestHistoryConfirmation(_ entry: HistoryVersion, delete: Bool) {
        guard manageDaemon, status.running, !status.id.isEmpty,
              entry.isActionable, historyEntries.contains(entry),
              let generation = historyDisplayedGeneration,
              StatusLogic.historyGenerationMatches(displayed: generation, current: status.history?.generation) else {
            historyError = L("History changed. Refresh the list before choosing a version.")
            return
        }
        historyConfirmation = delete
            ? .delete(entry, daemonID: status.id, generation: generation)
            : .restore(entry, daemonID: status.id, generation: generation, variant: nil)
    }

    func cancelHistoryConfirmation() {
        historyConfirmation = nil
    }

    private func isCurrentHistoryAction(_ sequence: Int, daemonID: String, generation: Int64, entry: HistoryVersion) -> Bool {
        !Task.isCancelled && historyActionSequence == sequence && historyActionInFlight
            && StatusLogic.historyFeedbackMatches(daemonID: daemonID, generation: generation, current: status)
            && historyDisplayedGeneration == generation && historyEntries.contains(entry)
    }

    private func finishHistoryAction(_ sequence: Int) {
        guard historyActionSequence == sequence else { return }
        historyActionInFlight = false
        historyActionTask = nil
    }

    private func isPresentedHistoryConfirmation(_ action: HistoryConfirmation) -> Bool {
        guard let presented = historyConfirmation else { return false }
        switch (presented, action) {
        case (.restore(let shown, let shownDaemon, let shownGeneration, _),
              .restore(let requested, let requestedDaemon, let requestedGeneration, _)):
            return shown == requested && shownDaemon == requestedDaemon && shownGeneration == requestedGeneration
        case (.delete(let shown, let shownDaemon, let shownGeneration),
              .delete(let requested, let requestedDaemon, let requestedGeneration)):
            return shown == requested && shownDaemon == requestedDaemon && shownGeneration == requestedGeneration
        default:
            return false
        }
    }

    func confirmHistoryAction(_ confirmation: HistoryConfirmation) {
        guard manageDaemon, !historyActionInFlight,
              isPresentedHistoryConfirmation(confirmation),
              confirmation.daemonID == status.id, !confirmation.daemonID.isEmpty else { return }
        historyConfirmation = nil
        let entry: HistoryVersion
        let daemonID: String
        let generation: Int64
        switch confirmation {
        case .restore(let version, let displayedDaemonID, let displayedGeneration, let variant):
            daemonID = displayedDaemonID
            guard variant == "original" || (variant == "snapshot" && version.changed && version.hasSnapshot) else {
                historyError = L("Choose a restore version.")
                return
            }
            entry = version
            generation = displayedGeneration
        case .delete(let version, let displayedDaemonID, let displayedGeneration):
            daemonID = displayedDaemonID
            entry = version
            generation = displayedGeneration
        }
        guard status.running,
              entry.isActionable, historyEntries.contains(entry),
              StatusLogic.historyGenerationMatches(displayed: generation, current: status.history?.generation),
              historyDisplayedGeneration == generation else {
            historyError = L("History changed. Refresh the list before choosing a version.")
            return
        }

        historyActionSequence += 1
        let sequence = historyActionSequence
        historyActionTask?.cancel()
        historyActionInFlight = true
        historyError = nil
        historyRestoreName = nil
        let displayedEntries = historyEntries
        historyActionTask = Task { [weak self] in
            guard let self else { return }
            let fresh = await self.fetchFreshStatus()
            let mayPost = self.isCurrentHistoryAction(sequence, daemonID: daemonID, generation: generation, entry: entry)
                && StatusLogic.isCurrentStatusResponse(fresh.sequence, currentSequence: self.statusRequestSequence)
                && StatusLogic.historyActionPreflightMatches(
                    freshStatus: fresh.status,
                    daemonID: daemonID,
                    generation: generation,
                    entry: entry,
                    entries: displayedEntries
                )
            guard mayPost else {
                guard self.historyActionSequence == sequence else { return }
                self.finishHistoryAction(sequence)
                self.historyError = fresh.status == nil
                    ? L("Could not verify daemon status. No history action was sent.")
                    : L("History changed. Refresh the list before choosing a version.")
                return
            }
            guard !Task.isCancelled,
                  self.historyActionSequence == sequence,
                  StatusLogic.isCurrentStatusResponse(fresh.sequence, currentSequence: self.statusRequestSequence),
                  self.status.id == daemonID,
                  self.historyDisplayedGeneration == generation,
                  self.historyEntries.contains(entry) else { return }

            let client = self.client
            let result: Result<String?, Error> = await Task.detached {
                do {
                    switch confirmation {
                    case .restore(let version, _, let displayedGeneration, let variant):
                        guard let variant else {
                            throw ControlClient.Failure.api(400, "history_invalid", "A restore variant is required.")
                        }
                        let response = try client.post(
                            "/history/restore",
                            request: HistoryRestoreRequest(generation: displayedGeneration, id: version.id, variant: variant),
                            response: HistoryRestoreResponse.self,
                            timeout: 30
                        )
                        guard !response.name.isEmpty else {
                            throw ControlClient.Failure.api(200, "history_unavailable", "Restore completed without a returned name.")
                        }
                        return .success(response.name)
                    case .delete(let version, _, let displayedGeneration):
                        let response = try client.post(
                            "/history/delete",
                            request: HistoryDeleteRequest(generation: displayedGeneration, id: version.id, confirm: true),
                            response: HistoryDeleteResponse.self
                        )
                        guard response.deleted else {
                            throw ControlClient.Failure.api(200, "history_unavailable", "Deletion was not confirmed.")
                        }
                        return .success(nil)
                    }
                } catch { return .failure(error) }
            }.value

            guard self.isCurrentHistoryAction(sequence, daemonID: daemonID, generation: generation, entry: entry) else { return }
            self.finishHistoryAction(sequence)
            switch result {
            case .success(let name):
                self.historyRestoreName = name
                self.historyError = nil
                await self.poll()
                guard self.historyActionSequence == sequence,
                      StatusLogic.historyFeedbackMatches(daemonID: daemonID, generation: generation, current: self.status) else { return }
                self.loadHistory(reset: true, preserveFeedback: true)
            case .failure(let error):
                if let failure = error as? ControlClient.Failure {
                    switch failure {
                    case .notRunning, .tooLarge:
                        self.historyError = L("No confirmation was received. Refresh history before trying again.")
                    default:
                        self.historyError = self.localizedControlError(error)
                    }
                } else {
                    self.historyError = self.localizedControlError(error)
                }
                await self.poll()
            }
        }
    }

    private func cancelHistoryLoad() {
        historyRequestSequence += 1
        historyLoadTask?.cancel()
        historyLoadTask = nil
        historyLoading = false
    }

    private func localizedMassDecisionError(_ error: Error) -> String {
        if let failure = error as? ControlClient.Failure {
            switch failure {
            case .api(_, let code, _):
                return StatusLogic.controlErrorKey(code: code).map { L($0) }
                    ?? L("The decision could not be completed. Review the latest status.")
            case .http(let code, _) where code == 409:
                return L("Candidate changed. Review the latest status and decide again.")
            default:
                return L("The decision status is unavailable. The request outcome is unknown; review the latest status.")
            }
        }
        return L("The decision could not be completed. Review the latest status.")
    }

    private func localizedControlError(_ error: Error) -> String {
        guard let failure = error as? ControlClient.Failure else {
            return L("The daemon is not responding")
        }
        switch failure {
        case .api(_, let code, let message):
            return StatusLogic.controlErrorKey(code: code).map { L($0) } ?? L(message)
        case .http(let code, let message):
            return code == 404 ? L("History is not available on this daemon.") : L(message)
        case .tooLarge:
            return L("The daemon response was too large.")
        case .notRunning:
            return L("The daemon is not responding")
        }
    }

    // MARK: Массовые изменения

    func requestMassChangeConfirmation(_ displayed: MassChangeStatus, decision: String) {
        guard manageDaemon, status.running, !status.id.isEmpty,
              StatusLogic.canConfirmMassChange(displayed, current: status.massChange),
              decision == "approve" || decision == "decline",
              !massChangePending else {
            massChangeNotice = L("Candidate changed. Review the latest status and decide again.")
            return
        }
        massChangeConfirmation = MassChangeConfirmation(daemonID: status.id, displayed: displayed, decision: decision)
    }

    func cancelMassChangeConfirmation() {
        massChangeConfirmation = nil
    }

    private func isCurrentMassTask(_ sequence: Int, daemonID: String) -> Bool {
        !Task.isCancelled && massChangeTaskSequence == sequence && massChangePending
            && status.running && status.id == daemonID
    }

    private func finishMassDecision(_ sequence: Int, notice: String) {
        guard massChangeTaskSequence == sequence else { return }
        massChangePending = false
        massChangeNotice = notice
        massChangeTask = nil
    }

    func confirmMassChange(_ confirmation: MassChangeConfirmation) {
        guard manageDaemon, massChangeConfirmation == confirmation,
              confirmation.daemonID == status.id, !confirmation.daemonID.isEmpty else { return }
        massChangeConfirmation = nil
        guard status.running, !massChangePending,
              StatusLogic.canConfirmMassChange(confirmation.displayed, current: status.massChange) else {
            massChangeNotice = L("Candidate changed. Review the latest status and decide again.")
            return
        }

        massChangeTaskSequence += 1
        let sequence = massChangeTaskSequence
        massChangeTask?.cancel()
        massChangePending = true
        massChangeNotice = L("Checking the decision with the daemon…")
        let daemonID = confirmation.daemonID
        let displayed = confirmation.displayed
        let decision = confirmation.decision
        let client = self.client
        massChangeTask = Task { [weak self] in
            guard let self else { return }
            let fresh = await self.fetchFreshStatus()
            let mayPost = self.isCurrentMassTask(sequence, daemonID: daemonID)
                && StatusLogic.isCurrentStatusResponse(fresh.sequence, currentSequence: self.statusRequestSequence)
                && StatusLogic.massChangePreflightMatches(
                    freshStatus: fresh.status,
                    daemonID: daemonID,
                    displayed: displayed
                )
            guard mayPost else {
                guard self.massChangeTaskSequence == sequence else { return }
                self.finishMassDecision(
                    sequence,
                    notice: fresh.status == nil
                        ? L("Could not verify daemon status. No decision was sent.")
                        : L("Candidate changed. Review the latest status and decide again.")
                )
                return
            }
            guard !Task.isCancelled,
                  self.massChangeTaskSequence == sequence,
                  StatusLogic.isCurrentStatusResponse(fresh.sequence, currentSequence: self.statusRequestSequence),
                  self.status.id == daemonID,
                  StatusLogic.canConfirmMassChange(displayed, current: self.status.massChange),
                  let direction = displayed.direction,
                  let token = displayed.token else {
                return
            }

            let request = MassChangeDecisionRequest(
                direction: direction,
                peerId: direction == "inbound" ? displayed.peerId : nil,
                decision: decision,
                token: token
            )
            let accepted: Result<MassChangeDecisionAccepted, Error> = await Task.detached {
                do {
                    return .success(try client.post(
                        "/mass-change/decision",
                        request: request,
                        response: MassChangeDecisionAccepted.self,
                        acceptedStatusCodes: [202]
                    ))
                } catch { return .failure(error) }
            }.value
            guard self.isCurrentMassTask(sequence, daemonID: daemonID) else { return }

            let requestID: String
            switch accepted {
            case .success(let response):
                guard !response.requestId.isEmpty, response.state == "revalidating" else {
                    self.finishMassDecision(
                        sequence,
                        notice: L("The decision request is pending, not confirmed. Review the latest status.")
                    )
                    await self.poll()
                    return
                }
                requestID = response.requestId
            case .failure(let error):
                self.finishMassDecision(sequence, notice: self.localizedMassDecisionError(error))
                await self.poll()
                return
            }

            var terminalNotice: String?
            let clock = ContinuousClock()
            let deadline = clock.now.advanced(by: .seconds(300))
            let pathAllowed = CharacterSet(charactersIn: "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~")
            guard let pathID = requestID.addingPercentEncoding(withAllowedCharacters: pathAllowed), !pathID.isEmpty else {
                self.finishMassDecision(
                    sequence,
                    notice: L("The decision request could not be tracked. Review the latest status.")
                )
                await self.poll()
                return
            }
            while clock.now < deadline {
                guard self.isCurrentMassTask(sequence, daemonID: daemonID) else { return }
                let result: Result<MassChangeDecisionResult, Error> = await Task.detached {
                    do { return .success(try client.get("/mass-change/decision/\(pathID)", as: MassChangeDecisionResult.self)) }
                    catch { return .failure(error) }
                }.value
                guard self.isCurrentMassTask(sequence, daemonID: daemonID) else { return }
                switch result {
                case .success(let status):
                    guard status.requestId == requestID else {
                        terminalNotice = L("The decision response did not match this request. Review the latest status.")
                        break
                    }
                    switch status.state {
                    case "approved":
                        guard StatusLogic.massDecisionResultMatches(status, requestID: requestID, decision: decision) else {
                            terminalNotice = L("The decision response did not match the requested decision. Review the latest status.")
                            break
                        }
                        terminalNotice = L(displayed.direction == "inbound"
                            ? "Decision confirmed. The exact set is applying; completion is still pending."
                            : "Decision confirmed by the daemon.")
                    case "declined":
                        guard StatusLogic.massDecisionResultMatches(status, requestID: requestID, decision: decision) else {
                            terminalNotice = L("The decision response did not match the requested decision. Review the latest status.")
                            break
                        }
                        terminalNotice = L("Decision declined. This exact set remains blocked until changed and rescanned.")
                    case "stale":
                        terminalNotice = L("Candidate changed. Review the latest status and decide again.")
                    case "blocked":
                        terminalNotice = status.errorCode.flatMap(StatusLogic.controlErrorKey(code:)).map { L($0) }
                            ?? L("The decision is blocked. Review the latest status.")
                    case "pending":
                        break
                    default:
                        break
                    }
                case .failure(let error):
                    if let failure = error as? ControlClient.Failure {
                        switch failure {
                        case .api(let code, let errorCode, _)
                            where code == 404 || errorCode == "mass_change_invalid":
                            terminalNotice = L("The decision status is unavailable. The request outcome is unknown; review the latest status.")
                        case .http(let code, _) where code == 404:
                            terminalNotice = L("The decision status is unavailable. The request outcome is unknown; review the latest status.")
                        default:
                            break
                        }
                    }
                }
                if terminalNotice != nil { break }
                do { try await Task.sleep(for: .seconds(1)) }
                catch { return }
            }

            guard self.isCurrentMassTask(sequence, daemonID: daemonID) else { return }
            self.finishMassDecision(
                sequence,
                notice: terminalNotice ?? L("Still checking. The decision is pending, not confirmed; review the latest status.")
            )
            await self.poll()
        }
    }

    // MARK: Действия

    private func perform(_ action: @escaping @Sendable (ControlClient) throws -> Void, staleTokenAware: Bool = false) {
        let client = self.client
        Task {
            let error: String? = await Task.detached {
                do { try action(client); return nil }
                catch ControlClient.Failure.api(_, let code, let message) {
                    return StatusLogic.controlErrorKey(code: code).map { L($0) } ?? L(message)
                } catch ControlClient.Failure.http(let code, let msg) {
                    if staleTokenAware, let key = StatusLogic.confirmationErrorKey(statusCode: code) { return L(key) }
                    return L(msg) // ошибки демона приходят по-английски — это ключи перевода
                } catch {
                    return L("The daemon is not responding")
                }
            }.value
            lastError = error
            await poll()
        }
    }

    func setPaused(_ paused: Bool) {
        perform { try $0.post(paused ? "/pause" : "/resume") }
    }

    func requestFolderConfirmation(_ action: FolderAction) {
        folderConfirmation = StatusLogic.confirmation(action: action, status: status)
    }

    func confirmFolder(_ confirmation: FolderConfirmation) {
        folderConfirmation = nil
        let action = confirmation.action.rawValue
        let token = confirmation.token
        perform({ try $0.post("/folder/confirm", json: ["token": token, "action": action]) }, staleTokenAware: true)
    }

    func pair(_ id: String) {
        pairing = nil
        perform { try $0.post("/pair", json: ["id": id]) }
    }

    func openFolder() {
        guard !status.folder.isEmpty else { return }
        NSWorkspace.shared.open(URL(fileURLWithPath: status.folder))
    }

    /// Показать файл из ленты в Finder.
    func reveal(_ name: String) {
        guard !status.folder.isEmpty else { return }
        let url = URL(fileURLWithPath: status.folder).appendingPathComponent(name)
        if FileManager.default.fileExists(atPath: url.path) {
            NSWorkspace.shared.activateFileViewerSelecting([url])
        } else {
            NSWorkspace.shared.open(url.deletingLastPathComponent())
        }
    }

    func openLog() {
        NSWorkspace.shared.open(SharedirPaths.log)
    }

    func copyID() {
        NSPasteboard.general.clearContents()
        NSPasteboard.general.setString(Format.prettyID(status.id), forType: .string)
    }

    /// Первый запуск: выбрать папку, создать конфиг и ключ, поднять демон.
    func chooseFolder() {
        let panel = NSOpenPanel()
        panel.canChooseDirectories = true
        panel.canChooseFiles = false
        panel.canCreateDirectories = true
        panel.prompt = L("Sync This Folder")
        panel.message = L("Choose the folder sharedir will keep in sync")
        NSApp.activate()
        guard panel.runModal() == .OK, let url = panel.url else { return }
        Task {
            do {
                try await runCLI(["init", "--folder", url.path])
                lastError = nil
                startDaemonIfNeeded(force: true)
            } catch ControlClient.Failure.http(_, let msg) {
                lastError = L(msg)
            } catch {
                lastError = L("The sharedir binary was not found")
            }
            await poll()
        }
    }

    func setLaunchAtLogin(_ on: Bool) {
        do {
            if on { try SMAppService.mainApp.register() } else { try SMAppService.mainApp.unregister() }
            lastError = nil
        } catch {
            lastError = L("Open at Login: %@", error.localizedDescription)
        }
        launchAtLogin = SMAppService.mainApp.status == .enabled
    }
}

enum FolderAction: String {
    case reset, rebind
}

struct FolderConfirmation: Equatable {
    let action: FolderAction
    let token: String
    let code: String
}

// MARK: - Локализация и форматирование

/// Перевод по английскому ключу из Localizable.strings (en — базовый язык).
func L(_ key: String, _ args: CVarArg...) -> String {
    let format = Bundle.main.localizedString(forKey: key, value: key, table: nil)
    return args.isEmpty ? format : String(format: format, locale: Format.locale, arguments: args)
}

enum Format {
    /// Язык, который macOS выбрала для приложения из en/ru, — по нему же
    /// форматируем числа и время, чтобы не смешивать «7:00 PM» с русским текстом.
    static let language = Bundle.main.preferredLocalizations.first ?? "en"
    static let locale = Locale(identifier: language == "ru" ? "ru_RU" : "en_US")

    static func prettyID(_ id: String) -> String {
        stride(from: 0, to: id.count, by: 4).map { i -> String in
            let start = id.index(id.startIndex, offsetBy: i)
            let end = id.index(start, offsetBy: min(4, id.count - i))
            return String(id[start..<end])
        }.joined(separator: "-")
    }

    static func bytes(_ n: Int64) -> String {
        let units = language == "ru" ? ["Б", "КБ", "МБ", "ГБ", "ТБ"] : ["B", "KB", "MB", "GB", "TB"]
        var v = Double(max(n, 0)), i = 0
        while v >= 1000 && i < units.count - 1 { v /= 1000; i += 1 }
        let digits = i == 0 || v >= 100 ? 0 : 1
        return v.formatted(.number.precision(.fractionLength(digits)).locale(locale)) + " " + units[i]
    }

    static func time(_ d: Date) -> String {
        d.formatted(Date.FormatStyle(date: .omitted, time: .shortened).locale(locale))
    }

    static func number(_ n: Int) -> String {
        n.formatted(.number.locale(locale))
    }

    static func files(_ n: Int) -> String {
        let num = n.formatted(.number.locale(locale))
        guard language == "ru" else { return n == 1 ? "1 file" : "\(num) files" }
        let mod10 = n % 10, mod100 = n % 100
        if mod10 == 1 && mod100 != 11 { return "\(num) файл" }
        if (2...4).contains(mod10) && !(12...14).contains(mod100) { return "\(num) файла" }
        return "\(num) файлов"
    }

    static func percent(_ f: Double) -> String {
        f.formatted(.percent.precision(.fractionLength(0)).locale(locale))
    }

    static func speed(_ bytesPerSecond: Double) -> String {
        L("%@/s", bytes(Int64(bytesPerSecond)))
    }

    /// «Пн» / «Mon» для даты дня из статуса.
    static func weekday(_ day: String) -> String {
        let p = DateFormatter()
        p.locale = Locale(identifier: "en_US_POSIX")
        p.dateFormat = "yyyy-MM-dd"
        guard let d = p.date(from: day) else { return day }
        let f = DateFormatter()
        f.locale = locale
        f.setLocalizedDateFormatFromTemplate("EEE")
        return f.string(from: d).replacingOccurrences(of: ".", with: "").capitalized(with: locale)
    }

    static func kind(_ code: String) -> String {
        switch code {
        case "video": return L("Video")
        case "images": return L("Images")
        case "docs": return L("Documents")
        case "audio": return L("Audio")
        case "archive": return L("Archives")
        case "code": return L("Code")
        default: return L("Other")
        }
    }

    /// Время события: сегодня — только часы, иначе ещё и дата.
    static func eventTime(_ d: Date) -> String {
        Calendar.current.isDateInToday(d)
            ? time(d)
            : d.formatted(Date.FormatStyle(date: .abbreviated, time: .shortened).locale(locale))
    }

    static func ago(_ date: Date) -> String {
        if Date().timeIntervalSince(date) < 60 { return L("just now") }
        let f = RelativeDateTimeFormatter()
        f.locale = locale
        f.unitsStyle = .short
        return f.localizedString(for: date, relativeTo: Date())
    }

    static func abbreviatedPath(_ p: String) -> String {
        let home = FileManager.default.homeDirectoryForCurrentUser.path
        return p.hasPrefix(home) ? "~" + p.dropFirst(home.count) : p
    }
}
