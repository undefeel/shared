import Charts
import SwiftUI

/// Цвета текста системных меню. Явные NSColor, а не .primary/.secondary:
/// иерархические стили в окне MenuBarExtra и в ImageRenderer иногда
/// резолвятся по appearance приложения, а не окна.
private let labelColor = Color(nsColor: .labelColor)
private let secondaryColor = Color(nsColor: .secondaryLabelColor)

/// Размер окна меню. У ScrollView нет собственной высоты, поэтому в окне
/// MenuBarExtra он схлопывался в полоску в несколько точек. Высоту задаём
/// явно: постоянная 620 pt, ограниченная видимой областью экрана, чтобы окно
/// влезало на маленьких дисплеях. Размер не зависит от содержимого и вкладки,
/// поэтому окно не пересчитывает себя вслед за контентом.
enum MenuSizing {
    static let width: CGFloat = 360
    static let preferredHeight: CGFloat = 620
    /// Запас, чтобы окно не упиралось в строку меню и док.
    private static let screenMargin: CGFloat = 80
    private static let minimumHeight: CGFloat = 240

    static var height: CGFloat {
        height(visibleScreenHeight: (NSScreen.main ?? NSScreen.screens.first)?.visibleFrame.height)
    }

    /// Высота окна для видимой области экрана; nil — экран недоступен.
    static func height(visibleScreenHeight: CGFloat?) -> CGFloat {
        guard let visible = visibleScreenHeight else { return preferredHeight }
        return max(minimumHeight, min(preferredHeight, visible - screenMargin))
    }
}

/// Содержимое окна MenuBarExtra в стиле системных меню (Wi-Fi, Bluetooth).
struct MenuContent: View {
    @EnvironmentObject var store: Store

    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 0) {
                header
                if store.status.folderError != nil {
                    MenuDivider()
                    blockedFolder
                }
                if store.status.running {
                    if let total = store.totalProgress {
                        ProgressView(value: total.fraction)
                            .progressViewStyle(MeterStyle(active: !store.status.paused, height: 5))
                            .padding(.horizontal, 8).padding(.top, 2).padding(.bottom, 4)
                    }
                    Picker(L("View"), selection: $store.tab) {
                        Text(L("Devices")).tag(MenuTab.devices)
                        Text(L("Activity")).tag(MenuTab.activity)
                        Text(L("History")).tag(MenuTab.history)
                    }
                    .pickerStyle(.segmented)
                    .labelsHidden()
                    .controlSize(.small)
                    .padding(.horizontal, 8).padding(.vertical, 4)
                    MenuDivider()
                    switch store.tab {
                    case .devices:
                        folderRow
                        MenuDivider()
                        devices
                        if !store.status.candidates.isEmpty {
                            MenuDivider()
                            candidates
                        }
                        if store.status.bytes > 0 {
                            MenuDivider()
                            FolderBreakdown()
                        }
                    case .activity:
                        ActivityView()
                    case .history:
                        HistoryView()
                    }
                } else {
                    switch store.phase {
                    case .setup:
                        MenuDivider()
                        SetupView()
                    case .notRunning, .starting:
                        MenuDivider()
                        NotRunningView()
                    default:
                        EmptyView()
                    }
                }
                if let change = store.status.massChange {
                    MenuDivider()
                    MassChangePanel(change: change)
                } else if let notice = store.massChangeNotice {
                    MenuDivider()
                    Text(notice)
                        .font(.system(size: 11))
                        .foregroundStyle(secondaryColor)
                        .fixedSize(horizontal: false, vertical: true)
                        .padding(.horizontal, 8)
                }
                if let warning = StatusLogic.scanErrorText(for: store.status) {
                    MenuDivider()
                    scanWarning(warning)
                }
                if let err = store.lastError {
                    Text(err)
                        .font(.system(size: 11))
                        .foregroundStyle(.red)
                        .padding(.horizontal, 8)
                        .padding(.vertical, 4)
                        .fixedSize(horizontal: false, vertical: true)
                }
                MenuDivider()
                footer
            }
            .foregroundStyle(labelColor)
            .padding(6)
        }
        .frame(width: MenuSizing.width, height: MenuSizing.height)
    }

    // MARK: Заголовок

    private var header: some View {
        HStack(alignment: .center, spacing: 10) {
            VStack(alignment: .leading, spacing: 2) {
                Text(verbatim: "sharedir").font(.system(size: 13, weight: .bold))
                Text(headline).font(.system(size: 11)).foregroundStyle(secondaryColor)
            }
            Spacer()
            if store.status.running && store.status.folderError == nil {
                Toggle(L("Sync"), isOn: Binding(
                    get: { !store.status.paused },
                    set: { store.setPaused(!$0) }
                ))
                .toggleStyle(.switch)
                .controlSize(.mini)
                .labelsHidden()
                .help(store.status.paused ? L("Resume syncing") : L("Pause syncing"))
            }
        }
        .padding(.horizontal, 8)
        .padding(.top, 6)
        .padding(.bottom, 4)
    }

    private var headline: String {
        let st = store.status
        if let key = StatusLogic.headlineKey(for: st) { return L(key) }
        switch store.phase {
        case .setup: return L("Setup needed")
        case .starting: return L("Starting…")
        case .notRunning: return L("Daemon isn’t running")
        case .paused:
            if let p = store.totalProgress {
                return L("Paused · %@ received", Format.percent(p.fraction))
            }
            return L("Syncing is paused")
        case .incompatible: return L("Update the other machine to the same sharedir version")
        case .noPeers: return L("No paired devices")
        case .offline: return L("Offline — changes will sync later")
        case .syncing:
            if let p = store.totalProgress {
                return L("Syncing · %@ · %@ left", Format.percent(p.fraction), Format.bytes(p.leftBytes))
            }
            return L("Syncing…")
        case .synced:
            if let last = st.peers.compactMap(\.lastSync).max() {
                return L("Up to date · %@", Format.time(last))
            }
            return L("Up to date")
        }
    }

    private var blockedFolder: some View {
        VStack(alignment: .leading, spacing: 7) {
            Label(L("Folder sync stopped"), systemImage: "exclamationmark.triangle.fill")
                .font(.system(size: 13, weight: .semibold))
                .foregroundStyle(.orange)
            Text(folderErrorDescription)
                .font(.system(size: 11)).foregroundStyle(secondaryColor)
                .fixedSize(horizontal: false, vertical: true)
            if !store.status.folder.isEmpty {
                Text(Format.abbreviatedPath(store.status.folder))
                    .font(.system(size: 10, design: .monospaced)).foregroundStyle(secondaryColor)
                    .lineLimit(2).truncationMode(.middle)
            }
            if let confirmation = store.folderConfirmation {
                // Подтверждение прямо в меню, как у сопряжения: системный
                // confirmationDialog внутри MenuBarExtra не вызывал действие кнопки.
                VStack(alignment: .leading, spacing: 6) {
                    Text(confirmationTitle).font(.system(size: 12, weight: .semibold))
                    Text(confirmationMessage)
                        .font(.system(size: 11)).foregroundStyle(secondaryColor)
                        .fixedSize(horizontal: false, vertical: true)
                    HStack(spacing: 8) {
                        Button(L("Cancel")) { withAnimation(.snappy) { store.folderConfirmation = nil } }
                            .controlSize(.small)
                        Button(confirmationButton, role: .destructive) { store.confirmFolder(confirmation) }
                            .controlSize(.small)
                            .tint(.red)
                    }
                }
                .padding(8)
                .background(RoundedRectangle(cornerRadius: 6).fill(Color.orange.opacity(0.08)))
            } else {
                HStack(spacing: 8) {
                    Button(L("Start over…")) { withAnimation(.snappy) { store.requestFolderConfirmation(.reset) } }
                        .controlSize(.small)
                    Button(L("Keep this folder…")) { withAnimation(.snappy) { store.requestFolderConfirmation(.rebind) } }
                        .controlSize(.small)
                }
            }
        }
        .padding(.horizontal, 8).padding(.vertical, 6)
    }

    private var folderErrorDescription: String {
        switch store.status.folderError?.code {
        case "root_empty": return L("The folder is empty, but it had files before. Sync is stopped until you choose what to do.")
        case "root_unavailable": return L("The folder is unavailable. Reconnect its drive or choose an action below.")
        case "root_changed": return L("The folder at this path has changed. Choose how to continue.")
        case "commit_failed": return L("Changes could not be safely saved. Sync is stopped until you choose what to do.")
        default: return L("Sync is stopped until you choose what to do.")
        }
    }

    private var confirmationTitle: String {
        guard let c = store.folderConfirmation else { return "" }
        return L(c.action == .reset ? "Start over with this folder?" : "Use this folder as the same one?")
    }

    private var confirmationButton: String {
        guard let c = store.folderConfirmation else { return "" }
        return L(c.action == .reset ? "Start over" : "Keep this folder")
    }

    private var confirmationMessage: String {
        guard let c = store.folderConfirmation else { return "" }
        if c.action == .reset {
            return L("The old index will be archived. Files here and on other devices will stay. Their contents will sync as new and may create conflict copies.")
        }
        if c.code == "root_empty" {
            return L("The index will be kept. Because this folder is empty, all its files will be deleted from other devices.")
        }
        return L("The index will be kept. Anything missing from this folder will be deleted from other devices.")
    }

    // MARK: Папка

    /// Предупреждение об ошибке сканирования — не блок и не ошибка папки:
    /// синхронизация жива, просто локальные изменения не уходят, пока
    /// ошибка не устранится. По образцу строки статуса у Omarchy-виджета.
    private func scanWarning(_ text: String) -> some View {
        HStack(alignment: .top, spacing: 8) {
            Image(systemName: "exclamationmark.triangle.fill")
                .font(.system(size: 11))
                .foregroundStyle(Color.orange)
                .padding(.top, 2)
            Text(text)
                .font(.system(size: 11))
                .foregroundStyle(secondaryColor)
                .fixedSize(horizontal: false, vertical: true)
        }
        .padding(.horizontal, 8)
        .padding(.bottom, 4)
    }

    private var folderRow: some View {
        MenuRow(action: store.openFolder) {
            DeviceBadge(symbol: "folder.fill", active: true)
            VStack(alignment: .leading, spacing: 1) {
                Text(URL(fileURLWithPath: store.status.folder).lastPathComponent)
                    .font(.system(size: 13, weight: .medium))
                Text(verbatim: "\(Format.abbreviatedPath(store.status.folder)) · \(Format.files(store.status.files)) · \(Format.bytes(store.status.bytes))")
                    .font(.system(size: 11)).foregroundStyle(secondaryColor)
                    .lineLimit(1).truncationMode(.middle)
            }
            Spacer(minLength: 4)
            Text(L("Open")).font(.system(size: 11)).foregroundStyle(secondaryColor)
            Image(systemName: "chevron.right").font(.system(size: 10, weight: .semibold)).foregroundStyle(secondaryColor)
        }
    }

    // MARK: Устройства

    private var devices: some View {
        VStack(alignment: .leading, spacing: 0) {
            SectionTitle(L("Devices"))
            if store.status.peers.isEmpty {
                Text(L("None yet. Add a device below, then do the same on it."))
                    .font(.system(size: 12)).foregroundStyle(secondaryColor)
                    .padding(.horizontal, 8).padding(.bottom, 6)
                    .fixedSize(horizontal: false, vertical: true)
            }
            ForEach(store.status.peers) { peer in
                PeerRow(peer: peer)
            }
        }
    }

    // MARK: Найдено в сети

    private var candidates: some View {
        VStack(alignment: .leading, spacing: 0) {
            SectionTitle(L("Found on This Network"))
            ForEach(store.status.candidates) { c in
                HStack(spacing: 10) {
                    DeviceBadge(symbol: "laptopcomputer", active: false)
                    VStack(alignment: .leading, spacing: 1) {
                        Text(c.name ?? L("Incoming connection")).font(.system(size: 13, weight: .medium))
                        Text(c.addr ?? Format.prettyID(c.id).prefix(9) + "…")
                            .font(.system(size: 11)).foregroundStyle(secondaryColor)
                    }
                    Spacer()
                    if store.pairing != c.id {
                        Button(L("Add…")) { withAnimation(.snappy) { store.pairing = c.id } }
                            .controlSize(.small)
                    }
                }
                .padding(.horizontal, 8).padding(.vertical, 4)

                if store.pairing == c.id {
                    PairConfirm(candidate: c) {
                        store.pair(c.id)
                    } onCancel: {
                        withAnimation(.snappy) { store.pairing = nil }
                    }
                }
            }
        }
    }

    // MARK: Низ

    private var footer: some View {
        VStack(alignment: .leading, spacing: 0) {
            if !store.status.id.isEmpty {
                MenuRow(action: store.copyID) {
                    Text(L("Copy My ID"))
                    Spacer()
                    Text(Format.prettyID(store.status.id).prefix(9) + "…")
                        .font(.system(size: 11, design: .monospaced)).foregroundStyle(secondaryColor)
                }
            }
            HStack {
                Text(L("Open at Login"))
                Spacer()
                Toggle(L("Open at Login"), isOn: Binding(
                    get: { store.launchAtLogin },
                    set: { store.setLaunchAtLogin($0) }
                ))
                .toggleStyle(.switch).controlSize(.mini).labelsHidden()
            }
            .font(.system(size: 13))
            .padding(.horizontal, 8).padding(.vertical, 4)
            MenuDivider()
            MenuRow(action: store.openLog) { Text(L("Show Log…")); Spacer() }
            MenuRow(action: { NSApp.terminate(nil) }) {
                Text(L("Quit sharedir"))
                Spacer()
                Text(verbatim: "⌘Q").foregroundStyle(secondaryColor)
            }
            .keyboardShortcut("q")
        }
    }
}

private struct MassChangePanel: View {
    @EnvironmentObject var store: Store
    let change: MassChangeStatus

    var body: some View {
        VStack(alignment: .leading, spacing: 6) {
            Label(L(change.direction == "inbound" ? "Incoming mass change" : "Outgoing mass change"),
                  systemImage: "exclamationmark.triangle.fill")
                .font(.system(size: 12, weight: .semibold))
                .foregroundStyle(.orange)

            Text(L(StatusLogic.massChangeStateKey(change.state)))
                .font(.system(size: 11, weight: .medium))
                .fixedSize(horizontal: false, vertical: true)

            if change.direction == "inbound" {
                VStack(alignment: .leading, spacing: 2) {
                    Text(change.peerName.map { L("Peer: %@", $0) } ?? L("Peer identity"))
                        .font(.system(size: 11, weight: .medium))
                    if let peerId = change.peerId, !peerId.isEmpty {
                        Text(peerId)
                            .font(.system(size: 10, design: .monospaced))
                            .textSelection(.enabled)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                }
            }

            if let deleteCount = change.deleteCount, let replaceCount = change.replaceCount,
               let baselineFiles = change.baselineFiles {
                Text(L("Baseline: %@ · deletes: %@ · replacements: %@",
                       Format.files(baselineFiles), Format.files(deleteCount), Format.files(replaceCount)))
                    .font(.system(size: 11))
                    .monospacedDigit()
                    .fixedSize(horizontal: false, vertical: true)
            } else {
                Text(L("The daemon did not provide complete change counts. No decision is available."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
            }

            exampleList(L("Deletion examples"), paths: change.deleteExamples)
            exampleList(L("Replacement examples"), paths: change.replaceExamples)

            if let code = change.reasonCode, let key = StatusLogic.controlErrorKey(code: code) {
                Text(L(key))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
            } else if let reason = change.reason, !reason.isEmpty {
                Text(reason)
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
            }

            Text(L("Each decision applies only on this device."))
                .font(.system(size: 10))
                .foregroundStyle(secondaryColor)
                .fixedSize(horizontal: false, vertical: true)

            if let notice = store.massChangeNotice {
                Text(notice)
                    .font(.system(size: 11, weight: .medium))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
            }

            if change.canDecide {
                HStack(spacing: 8) {
                    Button(L("Approve…")) {
                        store.requestMassChangeConfirmation(change, decision: "approve")
                    }
                    .controlSize(.small)
                    .disabled(store.massChangePending)
                    .accessibilityLabel(L("Approve only this exact set on this device"))

                    Button(L("Decline…")) {
                        store.requestMassChangeConfirmation(change, decision: "decline")
                    }
                    .controlSize(.small)
                    .disabled(store.massChangePending)
                    .accessibilityLabel(L("Decline and keep it blocked until the files change and are rescanned"))
                }
            } else if change.state == "awaiting_decision" {
                Text(L("This change set cannot be decided from the available status. Refresh the daemon status."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
        .padding(.horizontal, 8)
        .padding(.vertical, 6)
        .confirmationDialog(
            massConfirmationTitle,
            isPresented: Binding(
                get: { store.massChangeConfirmation != nil },
                set: { if !$0 { store.cancelMassChangeConfirmation() } }
            ),
            titleVisibility: .visible
        ) {
            if let confirmation = store.massChangeConfirmation {
                if confirmation.decision == "approve" {
                    Button(L("Approve only this exact set on this device")) {
                        store.confirmMassChange(confirmation)
                    }
                } else {
                    Button(L("Decline and keep it blocked until the files change and are rescanned"), role: .destructive) {
                        store.confirmMassChange(confirmation)
                    }
                }
                Button(L("Cancel"), role: .cancel) { store.cancelMassChangeConfirmation() }
            }
        } message: {
            if let confirmation = store.massChangeConfirmation {
                Text(L("This decision is local to this device and applies only to the displayed set: %@ deletes, %@ replacements, out of %@ baseline files.",
                       Format.files(confirmation.displayed.deleteCount ?? 0),
                       Format.files(confirmation.displayed.replaceCount ?? 0),
                       Format.files(confirmation.displayed.baselineFiles ?? 0)))
            }
        }
    }

    private var massConfirmationTitle: String {
        guard let confirmation = store.massChangeConfirmation else { return "" }
        return L(confirmation.decision == "approve" ? "Approve this exact change set?" : "Decline this exact change set?")
    }

    @ViewBuilder
    private func exampleList(_ title: String, paths: [String]?) -> some View {
        VStack(alignment: .leading, spacing: 2) {
            Text(title).font(.system(size: 10, weight: .semibold)).foregroundStyle(secondaryColor)
            if let paths, !paths.isEmpty {
                ForEach(Array(paths.prefix(10).enumerated()), id: \.offset) { _, path in
                    Text(path)
                        .font(.system(size: 10, design: .monospaced))
                        .textSelection(.enabled)
                        .fixedSize(horizontal: false, vertical: true)
                }
            } else {
                Text(L("No path examples were provided."))
                    .font(.system(size: 10))
                    .foregroundStyle(secondaryColor)
            }
        }
    }
}

private struct HistoryView: View {
    @EnvironmentObject var store: Store

    var body: some View {
        VStack(alignment: .leading, spacing: 7) {
            SectionTitle(L("File history"))
            historySummary
            HStack(spacing: 6) {
                TextField(L("Filter by exact path"), text: $store.historyFilter)
                    .textFieldStyle(.roundedBorder)
                    .font(.system(size: 11))
                    .accessibilityLabel(L("Filter by exact path"))
                    .onSubmit { store.loadHistory(reset: true) }
                Button(L("Filter")) { store.loadHistory(reset: true) }
                    .controlSize(.small)
                    .disabled(store.historyLoading)
            }
            .padding(.horizontal, 8)

            HStack(spacing: 8) {
                if store.historyLoading { ProgressView().controlSize(.mini) }
                if let generation = store.historyDisplayedGeneration {
                    Text(L("Generation %@", generation.formatted(.number.locale(Format.locale))))
                        .font(.system(size: 10, design: .monospaced))
                        .foregroundStyle(secondaryColor)
                }
                Spacer()
                Button(L("Refresh")) { store.loadHistory(reset: true) }
                    .controlSize(.small)
                    .disabled(store.historyLoading)
            }
            .padding(.horizontal, 8)

            if let error = store.historyError {
                Text(error)
                    .font(.system(size: 11))
                    .foregroundStyle(.orange)
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.horizontal, 8)
            }
            if let name = store.historyRestoreName {
                Text(L("Restored as a new synchronized copy: %@", name))
                    .font(.system(size: 11, weight: .medium))
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.horizontal, 8)
            }

            if store.historyEntries.isEmpty && !store.historyLoading && store.historyError == nil {
                Text(L("No history versions are available for this path and generation."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.horizontal, 8)
            }
            ForEach(store.historyEntries) { entry in
                historyRow(entry)
            }
            if store.historyNextCursor != nil {
                Button(L("Load more history")) { store.loadMoreHistory() }
                    .controlSize(.small)
                    .padding(.horizontal, 8)
                    .disabled(store.historyLoading)
            }
            if let selected = store.historyEntries.first(where: { $0.id == store.selectedHistoryID }) {
                selectedVersion(selected)
            }
        }
        .onAppear { store.loadHistoryIfNeeded() }
        .confirmationDialog(
            historyConfirmationTitle,
            isPresented: Binding(
                get: { store.historyConfirmation != nil },
                set: { if !$0 { store.cancelHistoryConfirmation() } }
            ),
            titleVisibility: .visible
        ) {
            if let confirmation = store.historyConfirmation {
                switch confirmation {
                case .restore(let entry, let daemonID, let generation, _):
                    if entry.changed && entry.hasSnapshot {
                        Button(L("Restore latest retained bytes as a new copy")) {
                            store.confirmHistoryAction(.restore(entry, daemonID: daemonID, generation: generation, variant: "original"))
                        }
                        Button(L("Restore pre-change snapshot as a new copy")) {
                            store.confirmHistoryAction(.restore(entry, daemonID: daemonID, generation: generation, variant: "snapshot"))
                        }
                    } else {
                        Button(L("Restore as a new synchronized copy")) {
                            store.confirmHistoryAction(.restore(entry, daemonID: daemonID, generation: generation, variant: "original"))
                        }
                    }
                case .delete(let entry, let daemonID, let generation):
                    Button(L("Delete both versions permanently"), role: .destructive) {
                        store.confirmHistoryAction(.delete(entry, daemonID: daemonID, generation: generation))
                    }
                }
                Button(L("Cancel"), role: .cancel) { store.cancelHistoryConfirmation() }
            }
        } message: {
            if let confirmation = store.historyConfirmation {
                switch confirmation {
                case .restore(let entry, _, _, _):
                    if entry.changed && entry.hasSnapshot {
                        Text(L("The retained original bytes have changed. “Latest retained bytes” restores those bytes; “pre-change snapshot” restores the independent saved copy. Either choice creates a new synchronized file and keeps this history version."))
                    } else if entry.changed {
                        Text(L("The retained bytes have changed and no pre-change snapshot exists. Restore copies the current retained bytes into a new synchronized file."))
                    } else {
                        Text(L("Restore creates a new synchronized copy beside the original. It does not overwrite or consume this history version."))
                    }
                case .delete(let entry, _, _):
                    Text(L("Permanently delete %@ and both retained variants? A process holding an open descriptor may still write late changes into the history file.", entry.name))
                }
            }
        }
    }

    @ViewBuilder
    private var historySummary: some View {
        let summary = store.status.history
        let readingsUnavailable = StatusLogic.historyReadingsUnavailable(summary)
        VStack(alignment: .leading, spacing: 3) {
            if !readingsUnavailable, let summary, let used = summary.logicalBytes, used >= 0,
               let limit = summary.limitBytes, limit >= 0 {
                Text(L("History usage: %@ of %@", Format.bytes(used), Format.bytes(limit)))
                    .font(.system(size: 11))
            } else {
                Text(L("History usage and limit are unavailable."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
            }
            if !readingsUnavailable, let summary, let free = summary.freeBytes, free >= 0,
               let reserve = summary.reserveBytes, reserve >= 0 {
                Text(L("Volume free: %@ · reserve: %@", Format.bytes(free), Format.bytes(reserve)))
                    .font(.system(size: 11))
            } else {
                Text(L("Volume free space and reserve are unavailable."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
            }
            if !readingsUnavailable, let versions = summary?.versions, versions >= 0 {
                Text(L("Retained versions: %@", Format.number(versions)))
                    .font(.system(size: 11))
            } else {
                Text(L("History version count is unavailable."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
            }
            if let blocked = summary?.blocked {
                Text(blocked ? L("History is blocked") : L("History is available"))
                    .font(.system(size: 11, weight: blocked ? .semibold : .regular))
                    .foregroundStyle(blocked ? Color.orange : secondaryColor)
                if blocked {
                    let reason = summary?.reasonCode.flatMap { StatusLogic.historyReasonKey($0) }.map { L($0) }
                        ?? summary?.reason.map { L($0) }
                    Text(reason ?? L("History is blocked; the daemon did not provide a reason."))
                        .font(.system(size: 11))
                        .foregroundStyle(secondaryColor)
                        .fixedSize(horizontal: false, vertical: true)
                }
            } else {
                Text(L("History block status is unavailable."))
                    .font(.system(size: 11))
                    .foregroundStyle(secondaryColor)
            }
        }
        .padding(.horizontal, 8)
    }

    private func historyRow(_ entry: HistoryVersion) -> some View {
        Button { store.selectHistoryVersion(entry) } label: {
            VStack(alignment: .leading, spacing: 2) {
                Text(entry.name)
                    .font(.system(size: 11, weight: .medium))
                    .lineLimit(3)
                    .textSelection(.enabled)
                    .fixedSize(horizontal: false, vertical: true)
                Text("\(entry.event == "deleted" ? L("Deleted") : L("Replaced")) · \(sizeText(entry.size)) · \(entry.createdAt.formatted(Date.FormatStyle(date: .abbreviated, time: .shortened).locale(Format.locale)))")
                    .font(.system(size: 10))
                    .foregroundStyle(secondaryColor)
                    .fixedSize(horizontal: false, vertical: true)
                Text(entry.protected ? L("Protected version") : L("Not protected"))
                    .font(.system(size: 10))
                    .foregroundStyle(secondaryColor)
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .padding(.horizontal, 8)
            .padding(.vertical, 5)
            .background(RoundedRectangle(cornerRadius: 6)
                .fill(store.selectedHistoryID == entry.id ? Color.accentColor.opacity(0.12) : .clear))
        }
        .buttonStyle(.plain)
        .accessibilityLabel("\(entry.name), \(entry.event), \(sizeText(entry.size))")
        .disabled(store.historyLoading)
    }

    private func sizeText(_ size: Int64) -> String {
        size >= 0 ? Format.bytes(size) : L("Size unavailable")
    }

    private func selectedVersion(_ entry: HistoryVersion) -> some View {
        VStack(alignment: .leading, spacing: 6) {
            MenuDivider()
            Text(L("Selected version")).font(.system(size: 11, weight: .semibold))
            Text(entry.name)
                .font(.system(size: 11, design: .monospaced))
                .textSelection(.enabled)
                .fixedSize(horizontal: false, vertical: true)
            HStack(spacing: 8) {
                Button(L("Restore…")) { store.requestHistoryRestore(entry) }
                    .controlSize(.small)
                    .disabled(!entry.isActionable || store.historyLoading || store.historyActionInFlight)
                Button(L("Delete…"), role: .destructive) { store.requestHistoryDelete(entry) }
                    .controlSize(.small)
                    .disabled(!entry.isActionable || store.historyLoading || store.historyActionInFlight)
            }
            Text(L("Restores create a new synchronized copy; no history version is overwritten."))
                .font(.system(size: 10))
                .foregroundStyle(secondaryColor)
                .fixedSize(horizontal: false, vertical: true)
        }
        .padding(.horizontal, 8)
        .padding(.vertical, 4)
    }

    private var historyConfirmationTitle: String {
        switch store.historyConfirmation {
        case .restore(_, _, _, _): return L("Restore this history version?")
        case .delete(_, _, _): return L("Delete this history version permanently?")
        case nil: return ""
        }
    }
}

// MARK: - Строки

private struct PeerRow: View {
    @EnvironmentObject var store: Store
    let peer: DaemonStatus.Peer

    var body: some View {
        let progress = store.progress(for: peer)
        HStack(alignment: .top, spacing: 10) {
            DeviceBadge(symbol: "desktopcomputer", active: peer.connected && !peer.isPaused)
                .padding(.top, 1)
            VStack(alignment: .leading, spacing: 3) {
                HStack(alignment: .firstTextBaseline, spacing: 6) {
                    Text(peer.name).font(.system(size: 13, weight: .medium)).lineLimit(1)
                    link
                    Spacer(minLength: 4)
                    trailing(progress)
                }
                Text(status(progress)).font(.system(size: 11)).foregroundStyle(secondaryColor).lineLimit(1)
                // Полоска есть всегда, как в Omarchy: синяя — идёт приём,
                // серая полная — всё актуально, серая частичная — пауза, пустая — нет связи.
                ProgressView(value: progress?.fraction ?? (peer.connected && peer.isSynced ? 1 : 0))
                    .progressViewStyle(MeterStyle(active: peer.progress != nil, height: 4))
                    .padding(.top, 1)
            }
        }
        .padding(.horizontal, 8).padding(.vertical, 4)
    }

    @ViewBuilder
    private func trailing(_ progress: DaemonStatus.Progress?) -> some View {
        if let p = peer.progress {
            Text(Format.percent(p.fraction))
                .font(.system(size: 12, weight: .medium)).monospacedDigit()
        } else if peer.syncing {
            ProgressView().controlSize(.mini)
        } else if peer.connected && peer.isSynced {
            Image(systemName: "checkmark").font(.system(size: 11, weight: .semibold)).foregroundStyle(secondaryColor)
        }
    }

    /// Как идёт связь: напрямую (с IP) или через relay. Через relay медленнее —
    /// эта подпись темнее, чтобы бросалась в глаза.
    @ViewBuilder
    private var link: some View {
        if peer.connected, let addr = peer.addr, !addr.isEmpty {
            let relay = addr == "relay"
            HStack(spacing: 3) {
                Image(systemName: relay ? "cloud" : "arrow.left.and.right")
                    .font(.system(size: 9, weight: .semibold))
                Text(relay ? L("via relay") : L("direct") + " · " + Self.host(addr))
                    .lineLimit(1)
            }
            .font(.system(size: 11))
            .foregroundStyle(relay ? labelColor : secondaryColor)
            .help(relay ? L("Connected through the relay server") : L("Connected directly on the local network"))
        }
    }

    /// «192.168.0.17:22100» → «192.168.0.17», «[fe80::1]:22100» → «fe80::1».
    static func host(_ addr: String) -> String {
        if let url = URLComponents(string: "tcp://" + addr), let h = url.host, !h.isEmpty {
            return h.trimmingCharacters(in: CharacterSet(charactersIn: "[]"))
        }
        return addr
    }

    private func status(_ progress: DaemonStatus.Progress?) -> String {
        StatusLogic.peerStatusText(peer, progress: progress, speed: store.speeds[peer.id])
    }
}

// MARK: - Состав папки

private struct FolderBreakdown: View {
    @EnvironmentObject var store: Store

    /// Четыре крупных типа, остальное — в «Другое».
    private var slices: [DaemonStatus.Kind] {
        var top: [DaemonStatus.Kind] = []
        var other: Int64 = 0
        for k in store.status.kinds where k.bytes > 0 {
            if k.label != "other" && top.count < 4 { top.append(k) } else { other += k.bytes }
        }
        if other > 0 { top.append(.init(label: "other", bytes: other)) }
        return top
    }

    var body: some View {
        let slices = self.slices
        let total = max(1, slices.reduce(Int64(0)) { $0 + $1.bytes })
        VStack(alignment: .leading, spacing: 0) {
            HStack {
                SectionTitle(L("Folder Contents"))
                Spacer()
                Text(verbatim: "\(Format.files(store.status.files)) · \(Format.bytes(store.status.bytes))")
                    .font(.system(size: 11)).monospacedDigit().foregroundStyle(secondaryColor)
                    .padding(.horizontal, 8).padding(.top, 3)
            }
            GeometryReader { g in
                let gaps = CGFloat(max(0, slices.count - 1)) * 1.5
                HStack(spacing: 1.5) {
                    ForEach(slices) { k in
                        Rectangle().fill(kindColor(k.label))
                            .frame(width: max(2, (g.size.width - gaps) * CGFloat(k.bytes) / CGFloat(total)))
                    }
                }
            }
            .frame(height: 8)
            .clipShape(Capsule())
            .padding(.horizontal, 8).padding(.top, 2).padding(.bottom, 8)

            LazyVGrid(columns: [GridItem(.flexible(), spacing: 12), GridItem(.flexible())], alignment: .leading, spacing: 4) {
                ForEach(slices) { k in
                    HStack(spacing: 5) {
                        Circle().fill(kindColor(k.label)).frame(width: 7, height: 7)
                        Text(Format.kind(k.label)).lineLimit(1).truncationMode(.tail).layoutPriority(1)
                        Spacer(minLength: 2)
                        Text(Format.bytes(k.bytes)).monospacedDigit().foregroundStyle(secondaryColor)
                            .lineLimit(1).fixedSize()
                    }
                    .font(.system(size: 11))
                }
            }
            .padding(.horizontal, 8).padding(.bottom, 6)
        }
    }
}

private func kindColor(_ code: String) -> Color {
    switch code {
    case "video": return Color(nsColor: .systemRed)
    case "images": return Color(nsColor: .systemOrange)
    case "docs": return Color(nsColor: .systemBlue)
    case "audio": return Color(nsColor: .systemPink)
    case "archive": return Color(nsColor: .systemBrown)
    case "code": return Color(nsColor: .systemGreen)
    default: return Color(nsColor: .systemGray)
    }
}

// MARK: - Активность

/// Выбранный на графике день (через @StateObject: @State без Xcode не собрать).
final class ChartSelection: ObservableObject {
    @Published var day: String?
}

private struct ActivityView: View {
    @EnvironmentObject var store: Store
    @StateObject private var selection = ChartSelection()

    var body: some View {
        let days = store.status.days
        VStack(alignment: .leading, spacing: 0) {
            HStack {
                SectionTitle(L("Transferred This Week"))
                Spacer()
                if let today = days.last, today.total > 0 {
                    Text(L("today %@", Format.bytes(today.total)))
                        .font(.system(size: 11)).monospacedDigit().foregroundStyle(secondaryColor)
                        .padding(.horizontal, 8).padding(.top, 3)
                }
            }
            if days.contains(where: { $0.total > 0 }) {
                chart(days)
                Text(summary(days))
                    .font(.system(size: 11)).monospacedDigit().foregroundStyle(secondaryColor)
                    .padding(.horizontal, 8).padding(.top, 4).padding(.bottom, 4)
            } else {
                Text(L("Nothing transferred this week"))
                    .font(.system(size: 12)).foregroundStyle(secondaryColor)
                    .padding(.horizontal, 8).padding(.bottom, 6)
            }

            MenuDivider()
            SectionTitle(L("Recent Files"))
            if store.status.recent.isEmpty {
                Text(L("No changes yet"))
                    .font(.system(size: 12)).foregroundStyle(secondaryColor)
                    .padding(.horizontal, 8).padding(.bottom, 6)
            }
            ForEach(store.status.recent.prefix(6)) { ev in
                EventRow(event: ev)
            }
        }
    }

    private func chart(_ days: [DaemonStatus.Day]) -> some View {
        let received = L("Received"), sent = L("Sent")
        return Chart {
            ForEach(days) { d in
                BarMark(x: .value("Day", d.date), y: .value("Bytes", d.received))
                    .foregroundStyle(by: .value("Direction", received))
                BarMark(x: .value("Day", d.date), y: .value("Bytes", d.sent))
                    .foregroundStyle(by: .value("Direction", sent))
            }
            if let day = selection.day {
                RuleMark(x: .value("Day", day))
                    .foregroundStyle(Color(nsColor: .tertiaryLabelColor))
                    .lineStyle(StrokeStyle(lineWidth: 1))
            }
        }
        .chartForegroundStyleScale([received: Color.accentColor, sent: Color.accentColor.opacity(0.4)])
        .chartLegend(.hidden)
        .chartYAxis {
            AxisMarks(values: .automatic(desiredCount: 2)) { _ in
                AxisGridLine(stroke: StrokeStyle(lineWidth: 0.5, dash: [2, 3]))
            }
        }
        .chartXAxis {
            AxisMarks { value in
                AxisValueLabel {
                    if let date = value.as(String.self) {
                        Text(Format.weekday(date))
                            .font(.system(size: 10, weight: date == days.last?.date ? .semibold : .regular))
                            .foregroundStyle(date == days.last?.date ? labelColor : secondaryColor)
                    }
                }
            }
        }
        .chartXSelection(value: $selection.day)
        .frame(height: 96)
        .padding(.horizontal, 8).padding(.top, 2)
    }

    /// Под графиком: итог недели или выбранный день.
    private func summary(_ days: [DaemonStatus.Day]) -> String {
        if let sel = selection.day, let d = days.first(where: { $0.date == sel }) {
            return L("%@: received %@ · sent %@", Format.weekday(d.date), Format.bytes(d.received), Format.bytes(d.sent))
        }
        let r = days.reduce(Int64(0)) { $0 + $1.received }, s = days.reduce(Int64(0)) { $0 + $1.sent }
        return L("Received %@ · sent %@", Format.bytes(r), Format.bytes(s))
    }
}

private struct EventRow: View {
    @EnvironmentObject var store: Store
    let event: DaemonStatus.Event

    var body: some View {
        MenuRow(action: { if event.kind != "deleted" { store.reveal(event.name) } }) {
            Image(systemName: symbol)
                .font(.system(size: 15))
                .foregroundStyle(tint)
                .frame(width: 20)
            VStack(alignment: .leading, spacing: 1) {
                Text(event.name).font(.system(size: 12.5)).lineLimit(1).truncationMode(.middle)
                Text(meta).font(.system(size: 11)).foregroundStyle(secondaryColor).lineLimit(1)
            }
            Spacer(minLength: 0)
        }
    }

    private var symbol: String {
        switch event.kind {
        case "in": return "arrow.down.circle.fill"
        case "out": return "arrow.up.circle.fill"
        case "conflict": return "exclamationmark.triangle.fill"
        default: return "trash.circle"
        }
    }

    private var tint: Color {
        switch event.kind {
        case "in": return .accentColor
        case "out": return Color(nsColor: .systemGreen)
        case "conflict": return Color(nsColor: .systemOrange)
        default: return secondaryColor
        }
    }

    private var meta: String {
        var parts: [String]
        switch event.kind {
        case "in": parts = [L("from %@", event.peer)]
        case "out": parts = [L("to %@", event.peer)]
        case "conflict": parts = [L("conflict, both versions kept")]
        default: parts = [L("deleted")]
        }
        parts.append(Format.eventTime(event.time))
        if let size = event.size, size > 0, event.kind == "in" || event.kind == "out" { parts.append(Format.bytes(size)) }
        return parts.joined(separator: " · ")
    }
}

private struct PairConfirm: View {
    let candidate: DaemonStatus.Candidate
    let onConfirm: () -> Void
    let onCancel: () -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text(candidate.name.map { L("Make sure “%@” shows the same ID:", $0) } ?? L("Make sure the other device shows the same ID:"))
                .font(.system(size: 12)).foregroundStyle(secondaryColor)
                .fixedSize(horizontal: false, vertical: true)
            Text(Format.prettyID(candidate.id))
                .font(.system(size: 11.5, design: .monospaced))
                .textSelection(.enabled)
                .fixedSize(horizontal: false, vertical: true)
            HStack {
                Spacer()
                Button(L("Cancel"), action: onCancel).controlSize(.small)
                Button(L("Pair"), action: onConfirm).controlSize(.small).buttonStyle(.borderedProminent)
            }
        }
        .padding(10)
        .background(RoundedRectangle(cornerRadius: 9).fill(Color.primary.opacity(0.06)))
        .padding(.horizontal, 8).padding(.bottom, 6)
    }
}

private struct SetupView: View {
    @EnvironmentObject var store: Store

    var body: some View {
        VStack(spacing: 8) {
            Image(systemName: "folder.fill")
                .font(.system(size: 22))
                .foregroundStyle(.white)
                .frame(width: 44, height: 44)
                .background(RoundedRectangle(cornerRadius: 12).fill(Color.accentColor))
            Text(L("No folder chosen yet")).font(.system(size: 13, weight: .semibold))
            Text(L("Its contents will sync with every paired device on your network."))
                .font(.system(size: 12)).foregroundStyle(secondaryColor)
                .multilineTextAlignment(.center)
                .fixedSize(horizontal: false, vertical: true)
            Button(L("Choose Folder…"), action: store.chooseFolder)
                .buttonStyle(.borderedProminent)
                .padding(.top, 4)
        }
        .frame(maxWidth: .infinity)
        .padding(.horizontal, 16).padding(.vertical, 16)
    }
}

private struct NotRunningView: View {
    @EnvironmentObject var store: Store

    var body: some View {
        HStack(spacing: 10) {
            DeviceBadge(symbol: "exclamationmark", active: false)
            VStack(alignment: .leading, spacing: 1) {
                Text(store.phase == .starting ? L("Starting the daemon…") : L("The daemon is not responding"))
                    .font(.system(size: 13, weight: .medium))
                Text(L("Details are in the log")).font(.system(size: 11)).foregroundStyle(secondaryColor)
            }
            Spacer()
            if store.phase == .notRunning {
                Button(L("Start")) { store.startDaemonIfNeeded(force: true) }.controlSize(.small)
            } else {
                ProgressView().controlSize(.mini)
            }
        }
        .padding(.horizontal, 8).padding(.vertical, 4)
    }
}

// MARK: - Мелкие компоненты

/// Полоска прогресса в духе NSProgressIndicator, но целиком на SwiftUI:
/// цвет задаём сами (акцент — идёт передача, серый — стоит), и она
/// рисуется в ImageRenderer для снимков.
struct MeterStyle: ProgressViewStyle {
    var active: Bool
    var height: CGFloat

    func makeBody(configuration: Configuration) -> some View {
        let f = min(1, max(0, configuration.fractionCompleted ?? 0))
        return GeometryReader { g in
            ZStack(alignment: .leading) {
                Capsule().fill(Color(nsColor: .labelColor).opacity(0.1))
                Capsule()
                    .fill(active ? Color.accentColor : Color(nsColor: .tertiaryLabelColor))
                    .frame(width: f > 0 ? max(height, g.size.width * f) : 0)
            }
        }
        .frame(height: height)
        .animation(.easeOut(duration: 0.3), value: f)
    }
}

/// Кружок с символом, как у устройств в меню Wi-Fi/Bluetooth.
struct DeviceBadge: View {
    let symbol: String
    let active: Bool

    var body: some View {
        Image(systemName: symbol)
            .font(.system(size: 12, weight: .medium))
            .foregroundStyle(active ? Color.white : labelColor.opacity(0.75))
            .frame(width: 26, height: 26)
            .background(Circle().fill(active ? Color.accentColor : Color(nsColor: .quaternaryLabelColor)))
    }
}

/// Строка-кнопка с подсветкой при наведении, как пункт системного меню.
struct MenuRow<Content: View>: View {
    let action: () -> Void
    @ViewBuilder let content: Content
    // @State в SDK — макрос, а его плагина нет в Command Line Tools;
    // @StateObject — обычная обёртка и собирается без Xcode.
    @StateObject private var hover = HoverFlag()

    var body: some View {
        Button(action: action) {
            HStack(spacing: 10) { content }
                .font(.system(size: 13))
                .foregroundStyle(labelColor)
                .padding(.horizontal, 8).padding(.vertical, 5)
                .frame(maxWidth: .infinity, alignment: .leading)
                .contentShape(Rectangle())
                .background(RoundedRectangle(cornerRadius: 7).fill(hover.on ? Color.primary.opacity(0.08) : .clear))
        }
        .buttonStyle(.plain)
        .onHover { hover.on = $0 }
    }
}

final class HoverFlag: ObservableObject {
    @Published var on = false
}

struct SectionTitle: View {
    let text: String
    init(_ text: String) { self.text = text }

    var body: some View {
        Text(text)
            .font(.system(size: 11, weight: .semibold))
            .foregroundStyle(secondaryColor)
            .padding(.horizontal, 8).padding(.top, 6).padding(.bottom, 3)
    }
}

struct MenuDivider: View {
    var body: some View {
        Divider().padding(.horizontal, 8).padding(.vertical, 4)
    }
}
