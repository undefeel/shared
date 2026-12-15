import CoreFoundation
import Foundation

@main
enum StatusTests {
    static func main() async throws {
        try testLegacyStatusDecodesWithoutOptionalErrors()
        try testOptionalHistoryMassStatusAndTypedRequests()
        try testUnavailableHistoryReadingsAreNotPresentedAsZero()
        try testPreflightAndPollSequenceGuards()
        try testHistoryQueryRoundTripsPlus()
        try testMassDecisionResultMatchesRequest()
        try testStatusFeedbackIdentityAndTokenDisappearance()
        try testStoreInvalidatesHistoryOnDaemonChange()
        try testFeatureCopyHasMatchingEnglishAndRussianKeys()
        try testBlockedFolderErrorDecodes()
        try testScanErrorDecodes()
        try testResetConfirmationUsesStatusToken()
        try testRebindConfirmationUsesStatusToken()
        try testStaleTokenMaps409ToReviewMessage()
        try testOtherFailureIsNotTreatedAsStaleToken()
        try testBlockedFolderNeverAppearsSynced()
        try testIncompatible()
        try testInvalidPeerIndexReasonAndRecovery()
        try testScanErrorTextIsAWarningNotABlock()
        try testRecentEventIDsDisambiguateSameSecond()
        try testSpawnPolicyBacksOffAndGivesUp()
        print("21 macOS status tests passed")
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

    static func testInvalidPeerIndexReasonAndRecovery() throws {
        let invalid = try decode(#"{"running":true,"peers":[{"id":"p1","name":"Laptop","connected":true,"syncing":false,"state":"retry","error_code":"invalid_peer_index","error_message":"peer index record 4 is invalid","failed":0}]}"#)
        let reason = StatusLogic.peerStatusText(invalid.peers[0], progress: nil, speed: nil)
        try expect(reason == "Invalid file index. Retrying automatically.", "invalid peer index shows its own reason")
        try expect(!reason.contains("0 files failed"), "invalid index is not a zero-failure retry")
        try expect(!reason.contains("record 4"), "raw peer error text is not used as the reason")

        let legacy = try decode(#"{"running":true,"peers":[{"id":"p1","name":"Laptop","connected":true,"syncing":false,"state":"retry","failed":3}]}"#)
        try expect(StatusLogic.peerStatusText(legacy.peers[0], progress: nil, speed: nil) == "3 files failed, retrying", "old daemon retry keeps its failed count")

        let recovered = try decode(#"{"running":true,"peers":[{"id":"p1","name":"Laptop","connected":true,"syncing":false,"state":"synced"}]}"#)
        try expect(StatusLogic.peerStatusText(recovered.peers[0], progress: nil, speed: nil) == "Up to date", "valid status clears the warning")

        let incompatible = try decode(#"{"running":true,"peers":[{"id":"p1","name":"Linux","connected":true,"syncing":false,"state":"retry","error_code":"protocol_incompatible","expected_protocol":2,"failed":0}]}"#)
        try expect(StatusLogic.peerStatusText(incompatible.peers[0], progress: nil, speed: nil) == "Update the other machine to the same sharedir version", "protocol incompatibility keeps precedence")

        let paused = try decode(#"{"running":true,"peers":[{"id":"p1","name":"Laptop","connected":true,"syncing":false,"state":"paused","error_code":"invalid_peer_index"}]}"#)
        try expect(StatusLogic.peerStatusText(paused.peers[0], progress: nil, speed: nil) == "Paused", "pause keeps precedence")

        let blocked = try decode(#"{"running":true,"folder_error":{"code":"root_changed","message":"changed","token":"t-1"},"peers":[{"id":"p1","name":"Laptop","connected":true,"syncing":false,"state":"retry","error_code":"invalid_peer_index","failed":0}]}"#)
        try expect(StatusLogic.phase(for: blocked, hasConfig: true, daemonStarting: false) == .notRunning, "blocked root still wins over peer retry")

        let ru = try String(contentsOfFile: "macos/Resources/ru.lproj/Localizable.strings", encoding: .utf8)
        try expect(ru.contains("\"Invalid file index. Retrying automatically.\" = "), "invalid peer index reason is translated")
    }

    static func testLegacyStatusDecodesWithoutOptionalErrors() throws {
        let status = try decode(#"{"running":true,"peers":[]}"#)
        try expect(status.running, "legacy status running")
        try expect(status.folderError == nil, "legacy status has no folder_error")
        try expect(status.scanError == nil, "legacy status has no scan_error")
        try expect(status.history == nil && status.massChange == nil, "legacy status has no optional feature blocks")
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

    static func testOptionalHistoryMassStatusAndTypedRequests() throws {
        let status = try decode(#"{"running":true,"history":{"generation":0,"versions":2,"logical_bytes":4096,"limit_bytes":8192,"free_bytes":16384,"reserve_bytes":2048,"blocked":true,"reason_code":"history_capacity","reason":"not enough space"},"mass_change":{"direction":"inbound","peer_id":"peer-full-id","peer_name":"Laptop","state":"awaiting_decision","delete_count":1,"replace_count":0,"baseline_files":5,"delete_examples":["old/file"],"replace_examples":null,"token":"secret-token","reason_code":"threshold_exceeded","reason":"one deletion is over the threshold"}}"#)
        try expect(status.history?.generation == 0, "generation zero remains valid")
        try expect(status.history?.logicalBytes == 4096 && status.history?.freeBytes == 16384, "history counters decode")
        try expect(status.history?.blocked == true && status.history?.reasonCode == "history_capacity", "history block reason decodes")
        guard let change = status.massChange else { throw TestFailure("mass-change status decodes") }
        try expect(change.peerId == "peer-full-id" && change.deleteExamples == ["old/file"], "mass-change identity and examples decode")
        try expect(change.replaceExamples == nil && change.canDecide, "optional examples do not hide an actionable exact set")
        try expect(StatusLogic.canConfirmMassChange(change, current: change), "displayed mass decision stays current")
        try expect(StatusLogic.massChangeStateKey("waiting_for_history") == "Waiting for history retention", "history wait has distinct state")
        try expect(StatusLogic.controlErrorKey(code: "mass_change_busy") == "Another change set is active. This set remains queued.", "busy decision has actionable copy")
        try expect(StatusLogic.controlErrorKey(code: "history_collision") == "History is blocked by a reserved directory ownership conflict.", "history collision reports reserved directory ownership conflict")
        try expect(StatusLogic.historyGenerationMatches(displayed: 0, current: 0), "history generation zero is actionable")
        try expect(!StatusLogic.historyGenerationMatches(displayed: 0, current: 1), "changed history generation is stale")

        let applying = try decode(#"{"running":true,"mass_change":{"direction":"inbound","peer_id":"peer-full-id","state":"applying","delete_count":1,"replace_count":0,"baseline_files":5}}"#).massChange
        try expect(!StatusLogic.canConfirmMassChange(change, current: applying), "changed or non-actionable status cannot submit an old token")

        let page = try StatusDecoder.makeDecoder().decode(
            HistoryPage.self,
            from: Data(#"{"generation":0,"entries":[{"id":"0123456789abcdef0123456789abcdef","name":"docs/file.txt","event":"replaced","created_at":"2026-12-14T12:00:00Z","size":4096,"protected":true,"has_snapshot":true,"changed":true}],"next_cursor":"next_1"}"#.utf8)
        )
        try expect(page.generation == 0 && page.entries.first?.createdAt != nil, "history page supports generation zero and UTC dates")
        try expect(page.entries.first?.hasSnapshot == true && page.nextCursor == "next_1", "history variants and pagination decode")
        try expect(page.entries.first?.isActionable == true, "well-formed history ID is actionable")
        let malformed = HistoryVersion(id: "not-an-id", name: "docs/file.txt", event: "replaced",
                                       createdAt: .distantPast, size: 1, protected: false,
                                       hasSnapshot: false, changed: false)
        try expect(!malformed.isActionable, "malformed history ID cannot be submitted")

        let deleteData = try JSONEncoder().encode(HistoryDeleteRequest(generation: 0, id: "0123456789abcdef0123456789abcdef", confirm: true))
        let delete = try JSONSerialization.jsonObject(with: deleteData) as! [String: Any]
        let generation = delete["generation"] as! NSNumber
        let confirmed = delete["confirm"] as! NSNumber
        try expect(CFGetTypeID(generation) != CFBooleanGetTypeID() && generation.int64Value == 0, "generation is numeric, including zero")
        try expect(CFGetTypeID(confirmed) == CFBooleanGetTypeID() && confirmed.boolValue, "history confirmation is a JSON Boolean")

        let massData = try JSONEncoder().encode(MassChangeDecisionRequest(
            direction: "inbound", peerId: "peer-full-id", decision: "approve", token: "secret-token"
        ))
        let mass = try JSONSerialization.jsonObject(with: massData) as! [String: Any]
        try expect(mass["direction"] as? String == "inbound" && mass["peer_id"] as? String == "peer-full-id", "decision uses the contract field names")
        try expect(mass["decision"] as? String == "approve" && mass["token"] as? String == "secret-token", "decision request retains exact user choice")
        let outboundData = try JSONEncoder().encode(MassChangeDecisionRequest(
            direction: "outbound", peerId: nil, decision: "decline", token: "secret-token"
        ))
        let outbound = try JSONSerialization.jsonObject(with: outboundData) as! [String: Any]
        try expect(outbound["peer_id"] == nil && outbound["decision"] as? String == "decline", "outbound decision omits peer identity")
    }

    static func testUnavailableHistoryReadingsAreNotPresentedAsZero() throws {
        func status(_ reasonCode: String, blocked: Bool, versions: Int, logicalBytes: Int) throws -> DaemonStatus {
            let history: [String: Any] = [
                "generation": 0, "versions": versions, "logical_bytes": logicalBytes,
                "limit_bytes": 8192, "free_bytes": 16384, "reserve_bytes": 2048,
                "blocked": blocked, "reason_code": reasonCode, "reason": "history explanation"
            ]
            return try StatusLogic.decode(JSONSerialization.data(withJSONObject: ["running": true, "history": history]))
        }

        for (code, versions, logicalBytes) in [("history_unavailable", 0, 0), ("history_collision", 7, 6144)] {
            let blocked = try status(code, blocked: true, versions: versions, logicalBytes: logicalBytes)
            try expect(blocked.history?.generation == 0, "unavailable history keeps valid generation zero")
            try expect(StatusLogic.historyReadingsUnavailable(blocked.history), "\(code) readings are unavailable")
            try expect(blocked.history?.blocked == true && blocked.history?.reason == "history explanation",
                       "\(code) blocked explanation remains available")
        }

        let healthyZero = try status("", blocked: false, versions: 0, logicalBytes: 0)
        try expect(!StatusLogic.historyReadingsUnavailable(healthyZero.history), "healthy zero usage remains valid")
        try expect(healthyZero.history?.versions == 0 && healthyZero.history?.logicalBytes == 0,
                   "healthy zero counters remain intact")

        for code in ["history_capacity", "history_path_limit", "history_free_floor"] {
            let verifiedBlock = try status(code, blocked: true, versions: 3, logicalBytes: 4096)
            try expect(!StatusLogic.historyReadingsUnavailable(verifiedBlock.history),
                       "\(code) retains verified measurements")
        }
    }

    static func testPreflightAndPollSequenceGuards() throws {
        let version = historyVersion()
        let current = try decode(#"{"running":true,"id":"daemon-1","history":{"generation":0},"mass_change":{"direction":"inbound","peer_id":"peer-1","state":"awaiting_decision","delete_count":1,"replace_count":0,"baseline_files":10,"token":"token-1"}}"#)
        try expect(!StatusLogic.historyActionPreflightMatches(
            freshStatus: nil, daemonID: "daemon-1", generation: 0, entry: version, entries: [version]
        ), "failed fresh status preflight rejects history action")
        try expect(StatusLogic.historyActionPreflightMatches(
            freshStatus: current, daemonID: "daemon-1", generation: 0, entry: version, entries: [version]
        ), "matching fresh status permits displayed history action")
        let otherDaemon = try decode(#"{"running":true,"id":"daemon-2","history":{"generation":0}}"#)
        try expect(!StatusLogic.historyActionPreflightMatches(
            freshStatus: otherDaemon, daemonID: "daemon-1", generation: 0, entry: version, entries: [version]
        ), "same generation from a different daemon is stale")
        let otherGeneration = try decode(#"{"running":true,"id":"daemon-1","history":{"generation":1}}"#)
        try expect(!StatusLogic.historyActionPreflightMatches(
            freshStatus: otherGeneration, daemonID: "daemon-1", generation: 0, entry: version, entries: [version]
        ), "changed generation is stale")
        try expect(!StatusLogic.historyActionPreflightMatches(
            freshStatus: current, daemonID: "daemon-1", generation: 0, entry: version, entries: []
        ), "entry missing from displayed page is stale")
        try expect(!StatusLogic.massChangePreflightMatches(
            freshStatus: nil, daemonID: "daemon-1", displayed: current.massChange!
        ), "failed fresh status preflight rejects mass decision")
        try expect(StatusLogic.massChangePreflightMatches(
            freshStatus: current, daemonID: "daemon-1", displayed: current.massChange!
        ), "exact fresh mass candidate permits preflight")
        let otherMass = try decode(#"{"running":true,"id":"daemon-1","mass_change":{"direction":"inbound","peer_id":"peer-1","state":"awaiting_decision","delete_count":1,"replace_count":0,"baseline_files":10,"token":"token-2"}}"#)
        try expect(!StatusLogic.massChangePreflightMatches(
            freshStatus: otherMass, daemonID: "daemon-1", displayed: current.massChange!
        ), "changed mass token is stale")
        try expect(StatusLogic.isCurrentStatusResponse(4, currentSequence: 4), "latest poll response is current")
        try expect(!StatusLogic.isCurrentStatusResponse(3, currentSequence: 4), "older concurrent poll response cannot overwrite newer status")
        try expect(StatusLogic.historyFeedbackMatches(daemonID: "daemon-1", generation: 0, current: current), "history result matches its originating daemon and generation")
        try expect(!StatusLogic.historyFeedbackMatches(daemonID: "daemon-2", generation: 0, current: current), "history result is not attributed to another daemon")
        try expect(!StatusLogic.historyFeedbackMatches(daemonID: "daemon-1", generation: 1, current: current), "history result is not attributed to another generation")
    }

    static func testHistoryQueryRoundTripsPlus() throws {
        let submittedPath = "docs/folder+name/file + final.txt"
        guard let path = StatusLogic.historyPath(generation: 0, cursor: "cursor+next", name: submittedPath),
              let components = URLComponents(string: "http://localhost\(path)"),
              let items = components.queryItems else {
            throw TestFailure("history query builds")
        }
        try expect(path.contains("%2B"), "literal plus is percent-encoded for Go URL query decoding")
        try expect(items.first(where: { $0.name == "name" })?.value == submittedPath, "exact path filter round-trips")
        try expect(items.first(where: { $0.name == "cursor" })?.value == "cursor+next", "pagination cursor round-trips")
    }

    static func testMassDecisionResultMatchesRequest() throws {
        let approved = MassChangeDecisionResult(requestId: "request-1", state: "approved", errorCode: nil)
        let declined = MassChangeDecisionResult(requestId: "request-1", state: "declined", errorCode: nil)
        try expect(StatusLogic.massDecisionResultMatches(approved, requestID: "request-1", decision: "approve"), "approve matches approved result")
        try expect(StatusLogic.massDecisionResultMatches(declined, requestID: "request-1", decision: "decline"), "decline matches declined result")
        try expect(!StatusLogic.massDecisionResultMatches(approved, requestID: "request-1", decision: "decline"), "approved result cannot confirm decline")
        try expect(!StatusLogic.massDecisionResultMatches(declined, requestID: "request-1", decision: "approve"), "declined result cannot confirm approve")
        try expect(!StatusLogic.massDecisionResultMatches(approved, requestID: "other-request", decision: "approve"), "mismatched request ID cannot confirm success")
    }

    static func testStatusFeedbackIdentityAndTokenDisappearance() throws {
        try expect(!StatusLogic.shouldClearMassChangeNotice(oldToken: "token-1", newToken: nil), "normal token disappearance keeps terminal feedback")
        try expect(StatusLogic.shouldClearMassChangeNotice(oldToken: "token-1", newToken: "token-2"), "a new candidate clears old terminal feedback")
    }

    @MainActor
    static func testStoreInvalidatesHistoryOnDaemonChange() throws {
        let store = Store(manageDaemon: false)
        store.tab = .devices
        let version = historyVersion()
        let page = HistoryPage(generation: 0, entries: [version], nextCursor: "next")
        let first = try decode(#"{"running":true,"id":"daemon-1","history":{"generation":0},"mass_change":{"direction":"inbound","peer_id":"peer-1","state":"awaiting_decision","delete_count":1,"replace_count":0,"baseline_files":10,"token":"token-1"}}"#)
        store.inject(first)
        store.injectHistoryPageForSnapshot(page, selectedID: version.id)
        store.historyConfirmation = .restore(version, daemonID: "daemon-1", generation: 0, variant: nil)
        store.massChangeConfirmation = MassChangeConfirmation(daemonID: "daemon-1", displayed: first.massChange!, decision: "approve")
        let second = try decode(#"{"running":true,"id":"daemon-2","history":{"generation":0},"mass_change":{"direction":"inbound","peer_id":"peer-1","state":"awaiting_decision","delete_count":1,"replace_count":0,"baseline_files":10,"token":"token-1"}}"#)
        store.inject(second)
        try expect(store.historyEntries.isEmpty && store.selectedHistoryID == nil, "daemon ID change invalidates history rows even at equal generation")
        try expect(store.historyDisplayedGeneration == 0, "new daemon history generation remains displayed")
        try expect(store.historyConfirmation == nil && store.massChangeConfirmation == nil, "daemon ID change invalidates outstanding confirmations")
        try expect(store.historyRestoreName == nil && store.historyError == nil, "daemon ID change clears old action feedback")
    }

    static func testFeatureCopyHasMatchingEnglishAndRussianKeys() throws {
        let marker = "/* History and mass-change UI. */"
        let en = try String(contentsOfFile: "macos/Resources/en.lproj/Localizable.strings", encoding: .utf8)
        let ru = try String(contentsOfFile: "macos/Resources/ru.lproj/Localizable.strings", encoding: .utf8)
        func keys(after marker: String, in contents: String) -> Set<String> {
            guard let start = contents.range(of: marker) else { return [] }
            return Set(contents[start.upperBound...].split(separator: "\n").compactMap { line in
                let line = line.trimmingCharacters(in: .whitespaces)
                let rest = line.dropFirst()
                guard line.first == "\"", let end = rest.range(of: "\" = ") else { return nil }
                return String(rest[..<end.lowerBound])
            })
        }
        let englishKeys = keys(after: marker, in: en)
        try expect(!englishKeys.isEmpty, "feature localization block exists")
        try expect(englishKeys == keys(after: marker, in: ru), "history and mass-change copy is bilingual")
    }

    private static func historyVersion() -> HistoryVersion {
        HistoryVersion(
            id: "0123456789abcdef0123456789abcdef",
            name: "docs/file.txt",
            event: "replaced",
            createdAt: .distantPast,
            size: 12,
            protected: true,
            hasSnapshot: true,
            changed: true
        )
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
