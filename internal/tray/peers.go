package tray

import (
	"fmt"

	"sharedir/internal/app"
	"sharedir/internal/i18n"
)

// peerTitle — строка устройства в меню: точка связи, имя и состояние.
// Состояние берётся из кода и счётчика, готовый текст — из словаря; текст
// ошибки пира не показывается.
func peerTitle(peer app.PeerStatus) string {
	dot := "○"
	if peer.Connected {
		dot = "●"
	}
	title := fmt.Sprintf("%s %s — %s", dot, sanitizeMenuText(peer.Name, 80), i18n.PeerStateText(peer.State, peer.ErrorCode, peer.Failed))
	if !peer.LastSync.IsZero() && peer.Connected {
		title += ", " + peer.LastSync.Format("15:04")
	}
	return title
}
