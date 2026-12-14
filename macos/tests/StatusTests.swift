import Foundation

@main
enum StatusTests {
    static func main() throws {
        try testLegacyStatusDecodesWithoutOptionalErrors()
        try testBlockedFolderErrorDecodes()
        try testScanErrorDecodes()
        try testResetConfirmationUsesStatusToken()
        try testRebindConfirmationUsesStatusToken()
        try testStaleTokenMaps409ToReviewMessage()
        try testOtherFailureIsNotTreatedAsStaleToken()
        try testBlockedFolderNeverAppearsSynced()
        try testIncompatible()
        try testScanErrorTextIsAWarningNotABlock()
        try testRecentEventIDsDisambiguateSameSecond()
        try testSpawnPolicyBacksOffAndGivesUp()
        print("12 macOS status tests passed")
    }


    static func testIncompatible() throws {
        var status = try decode(#"{"running":true,"syncing":true,"peers":[{"id":"v1","name":"Linux","connected":true,"syncing":false,"state":"incompatible","error_code":"protocol_incompatible","error_message":"expected 2","expected_protocol":2,"received_protocol":"1"}]}"#)
        try expect(status.peers[0].expectedProtocol == 2, "expected protocol")
        try expect(status.peers[0].receivedProtocol == "1", "v1 protocol")
        try expect(status.peers[0].errorMessage == "expected 2", "message decoded")
        try expect(StatusLogic.phase(for: status, hasConfig: true, daemonStarting: false) == .incompatible, "incompatible overrides syncing and connected")
        status.paused = true
        try expect(StatusLogic.phase(for: status, hasConfig: true, daemonStarting: false) == .paused, "pause wins")
        status.folderError = .init(code: "root_changed", message: "root", token: "token")
        try expect(StatusLogic.phase(for: status, hasConfig: true, daemonStarting: false) == .notRunning, "root wins")
        for language in ["en", "ru"] {
            let text = try String(contentsOfFile: "macos/Resources/\(language).lproj/Localizable.strings", encoding: .utf8)
            try expect(text.contains("\"Update the other machine to the same sharedir version\" = "), "update translation")
        }
    }

    static func testLegacyStatusDecodesWithoutOptionalErrors() throws {
        let status = try decode(#"{"running":true,"peers":[]}"#)
        try expect(status.running, "legacy status running")
        try expect(status.folderError == nil, "legacy status has no folder_error")
        try expect(status.scanError == nil, "legacy status has no scan_error")
    }

    static func testBlockedFolderErrorDecodes() throws {
        let status = try decode(#"{"running":true,"folder_error":{"code":"root_empty","message":"empty","token":"t-1"}}"#)
        try expect(status.folderError == .init(code: "root_empty", message: "empty", token: "t-1"), "blocked status error fields")
    }

    static func testScanErrorDecodes() throws {
        let status = try decode(#"{"running":true,"scan_error":{"message":"read failed","path":"dir/file","time":"2026-11-04T12:00:00Z"}}"#)
        try expect(status.scanError?.message == "read failed", "scan error message")
        try expect(status.scanError?.path == "dir/file", "scan error path")
        try expect(status.scanError?.time != nil, "scan error time")
    }

    static func testResetConfirmationUsesStatusToken() throws {
        let status = try blockedStatus()
        let confirmation = StatusLogic.confirmation(action: .reset, status: status)
        try expect(confirmation == .init(action: .reset, token: "token-1", code: "root_empty"), "reset confirmation fields")
    }

    static func testRebindConfirmationUsesStatusToken() throws {
        let status = try blockedStatus()
        let confirmation = StatusLogic.confirmation(action: .rebind, status: status)
        try expect(confirmation == .init(action: .rebind, token: "token-1", code: "root_empty"), "rebind confirmation fields")
    }

    static func testStaleTokenMaps409ToReviewMessage() throws {
        try expect(StatusLogic.confirmationErrorKey(statusCode: 409) == "Folder state changed. Review the latest status and confirm again.", "stale token message")
    }

    static func testOtherFailureIsNotTreatedAsStaleToken() throws {
        try expect(StatusLogic.confirmationErrorKey(statusCode: 400) == nil, "400 is not stale token")
    }

    static func testBlockedFolderNeverAppearsSynced() throws {
        let status = try decode(#"{"running":true,"folder_error":{"code":"root_changed","message":"changed","token":"t-1"},"peers":[{"id":"peer","name":"Peer","connected":true,"syncing":false,"state":"synced"}]}"#)
        let phase = StatusLogic.phase(for: status, hasConfig: true, daemonStarting: false)
        try expect(phase != .synced, "blocked folder phase")
        try expect(StatusLogic.headlineKey(for: status) == "Folder sync stopped", "blocked folder headline")
    }

    static func testScanErrorTextIsAWarningNotABlock() throws {
        let status = try decode(#"{"running":true,"scan_error":{"message":"read failed","path":"dir/file","time":"2026-11-04T12:00:00Z"},"peers":[{"id":"p1","name":"Peer","connected":true,"syncing":false,"state":"synced"}]}"#)
        try expect(StatusLogic.scanErrorText(for: status) == "Scan error: read failed · dir/file", "scan error text with path")
        try expect(StatusLogic.phase(for: status, hasConfig: true, daemonStarting: false) == .synced, "scan error is not a block")
        try expect(StatusLogic.headlineKey(for: status) == nil, "scan error is not the headline")
        let noScanError = try decode(#"{"running":true,"peers":[]}"#)
        try expect(StatusLogic.scanErrorText(for: noScanError) == nil, "no scan error, no warning")
        let noPath = try decode(#"{"running":true,"scan_error":{"message":"permission denied"}}"#)
        try expect(StatusLogic.scanErrorText(for: noPath) == "Scan error: permission denied", "scan error text without path")
        for language in ["en", "ru"] {
            let text = try String(contentsOfFile: "macos/Resources/\(language).lproj/Localizable.strings", encoding: .utf8)
            try expect(text.contains("\"Scan error: %@\" = "), "scan error translation \(language)")
        }
    }

    static func testRecentEventIDsDisambiguateSameSecond() throws {
        let json = #"{"running":true,"recent":[{"time":"2026-11-04T12:00:00Z","kind":"in","name":"a.txt","peer":"laptop","size":10},{"time":"2026-11-04T12:00:00Z","kind":"in","name":"a.txt","peer":"laptop","size":20}]}"#
        let ids = try decode(json).recent.map(\.id)
        try expect(ids.count == 2 && ids[0] != ids[1], "same-second events get distinct ids")
        try expect(ids[0].hasSuffix("|in|a.txt") && !ids[0].hasSuffix("#2"), "first occurrence keeps the base id")
        let decodedAgain = try decode(json)
        try expect(decodedAgain.recent.map(\.id) == ids, "ids are stable across decodes")
    }

    static func testSpawnPolicyBacksOffAndGivesUp() throws {
        var policy = SpawnPolicy()
        var delays: [TimeInterval] = []
        for _ in 0..<5 {
            policy.noteSpawnFailure()
            delays.append(policy.interval)
        }
        try expect(delays == [5, 10, 20, 40, 60], "backoff doubles from 5 s up to 60 s")
        try expect(policy.gaveUp, "gives up after 5 failed spawns in a row")
        policy.noteSpawnFailure()
        try expect(policy.interval == 60, "interval stays capped")
        policy.reset()
        try expect(!policy.gaveUp && policy.failedSpawns == 0 && policy.interval == 5, "reset restores the initial state")
    }

    private static func blockedStatus() throws -> DaemonStatus {
        try decode(#"{"running":true,"folder_error":{"code":"root_empty","message":"empty","token":"token-1"}}"#)
    }

    private static func decode(_ json: String) throws -> DaemonStatus {
        try StatusLogic.decode(Data(json.utf8))
    }

    private static func expect(_ condition: @autoclosure () -> Bool, _ message: String) throws {
        guard condition() else { throw TestFailure(message) }
    }

    private struct TestFailure: Error, CustomStringConvertible {
        let message: String
        init(_ message: String) { self.message = message }
        var description: String { message }
    }
}
