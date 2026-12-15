import AppKit
import SwiftUI

/// Отладочный рендер панели в PNG: <имя>.light.png и <имя>.dark.png.
enum Snapshot {
    @MainActor
    static func render(to url: URL) async {
        // Snapshot mode does not contact the user's daemon or launch a process.
        let store = Store(manageDaemon: false)
        try? await Task.sleep(for: .seconds(2))
        let env = ProcessInfo.processInfo.environment
        // SHAREDIR_SNAPSHOT_STATUS=file.json — render an isolated status sample.
        if let path = env["SHAREDIR_SNAPSHOT_STATUS"] {
            for file in path.split(separator: ",").map(String.init) {
                if let data = FileManager.default.contents(atPath: file),
                   let st = try? StatusLogic.decode(data) {
                    store.inject(st)
                }
                try? await Task.sleep(for: .milliseconds(400))
            }
        } else {
            store.inject(DaemonStatus(running: false))
        }
        if let tab = env["SHAREDIR_SNAPSHOT_TAB"].flatMap(MenuTab.init(rawValue:)) { store.tab = tab }
        // Optional isolated history-page fixture for layout checks; no action result is injected.
        if let path = env["SHAREDIR_SNAPSHOT_HISTORY"],
           let data = FileManager.default.contents(atPath: path),
           let page = try? StatusDecoder.makeDecoder().decode(HistoryPage.self, from: data) {
            store.injectHistoryPageForSnapshot(page, selectedID: env["SHAREDIR_SNAPSHOT_HISTORY_ID"])
        }
        if ProcessInfo.processInfo.environment["SHAREDIR_SNAPSHOT_PAIR"] != nil {
            store.pairing = store.status.candidates.first?.id
        }

        // Темы рендерим по отдельности: смешанное дерево ImageRenderer
        // красит иерархические цвета по appearance приложения.
        for (name, appearance, scheme) in [("light", NSAppearance.Name.aqua, ColorScheme.light), ("dark", .darkAqua, .dark)] {
            NSApp.appearance = NSAppearance(named: appearance)
            // Размер панели не задаём: MenuContent сам держит размер живого окна,
            // а здесь остаются только внешние поля снимка.
            let view = panel(store)
                .environment(\.colorScheme, scheme)
                .padding(24)
                .background(Color(red: 0.51, green: 0.59, blue: 0.67))
            let hostingView = NSHostingView(rootView: view)
            let size = hostingView.fittingSize
            guard size.width >= 1, size.height >= 1 else { continue }
            hostingView.frame = NSRect(origin: .zero, size: size)
            hostingView.layoutSubtreeIfNeeded()
            guard let bitmap = hostingView.bitmapImageRepForCachingDisplay(in: hostingView.bounds) else { continue }
            hostingView.cacheDisplay(in: hostingView.bounds, to: bitmap)
            let out = url.deletingPathExtension().appendingPathExtension("\(name).png")
            if let png = bitmap.representation(using: .png, properties: [:]) {
                try? png.write(to: out)
            }
        }
        exit(0)
    }

    @MainActor
    private static func panel(_ store: Store) -> some View {
        MenuContent()
            .environmentObject(store)
            .background(.regularMaterial)
            .background(Color(nsColor: .windowBackgroundColor))
            .clipShape(RoundedRectangle(cornerRadius: 14))
    }
}
