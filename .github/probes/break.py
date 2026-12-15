# Temporary: break one safeguard, so CI can require the matching test to fail.
import pathlib, sys
S, L, C = ("pkg/libgm/%s.go" % n for n in ("session_handler", "longpoll", "client"))
CHECK = "httpErr.Resp.StatusCode == http.StatusUnauthorized {\n\t\t\ts.client.checkAuthSoon()"
BREAKS = {
    "never-pings": [(S, CHECK, CHECK.replace("StatusUnauthorized {", "StatusUnauthorized && false {"))],
    "no-delay": [(L, "const authCheckDelay = 5 * time.Second", "const authCheckDelay = 0 * time.Second")],
    "any-error": [(S, CHECK, CHECK.replace("httpErr.Resp.StatusCode == http.StatusUnauthorized {", "(httpErr.Resp.StatusCode == http.StatusUnauthorized || true) {"))],
    "ack-reports": [(S, "\t\t\ts.client.checkAuthSoon()", "\t\t\ts.client.triggerEvent(&events.PingFailed{Error: err})")],
    "wakes-for-nothing": [(L, "if c.phone.pingedRecently() {", "if false {")],
    "pings-in-recovery": [(L, "case <-dp.client.authCheck:\n\t\t\tif dp.recovering.Load() {", "case <-dp.client.authCheck:\n\t\t\tif false {")],
    "nil-keeps-handler": [(C, "\t\tc.evHandler.Store(nil)\n", "")],
    "plain-handler": [
        (C, "evHandler      atomic.Pointer[EventHandler]", "evHandler      EventHandler"),
        (C, "\tif eventHandler == nil {\n\t\tc.evHandler.Store(nil)\n\t\treturn\n\t}\n\tc.evHandler.Store(&eventHandler)\n", "\tc.evHandler = eventHandler\n"),
        (C, "if handler := c.evHandler.Load(); handler != nil {\n\t\t(*handler)(evt)", "if c.evHandler != nil {\n\t\tc.evHandler(evt)"),
    ],
}
for path, old, new in BREAKS[sys.argv[1]]:
    f = pathlib.Path(path); t = f.read_text()
    assert t.count(old) == 1, (sys.argv[1], path, t.count(old))
    f.write_text(t.replace(old, new))
