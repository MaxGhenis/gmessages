# Temporary: break one safeguard, so CI can require the matching test to fail.
import pathlib, sys
P = "pkg/libgm/session_handler.go"
BREAKS = {
    "no-grace": ("const ackUnauthorizedGrace = 4 * time.Second", "const ackUnauthorizedGrace = 0 * time.Second"),
    "no-restart": ("if !unauthorized {\n\t\ts.ackUnauthorizedSince = time.Time{}\n", "if !unauthorized {\n"),
    "no-reset-on-start": ("\ts.ackUnauthorizedSince = time.Time{}\n\tgo func() {", "\tgo func() {"),
    "never-reports": ("if expired {", "if false && expired {"),
}
old, new = BREAKS[sys.argv[1]]
f = pathlib.Path(P); t = f.read_text()
assert t.count(old) == 1, (sys.argv[1], t.count(old))
f.write_text(t.replace(old, new))
