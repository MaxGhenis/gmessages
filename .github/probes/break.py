import sys
P = "pkg/libgm/client.go"; s = open(P).read()
CASES = {
    "plain-handler": [
        ("evHandler      atomic.Pointer[EventHandler]", "evHandler      EventHandler"),
        ("c.evHandler.Store(nil)", "c.evHandler = nil"),
        ("c.evHandler.Store(&eventHandler)", "c.evHandler = eventHandler"),
        ("if handler := c.evHandler.Load(); handler != nil {\n\t\t(*handler)(evt)", "if c.evHandler != nil {\n\t\tc.evHandler(evt)"),
    ],
    "nil-keeps-handler": [("\t\tc.evHandler.Store(nil)\n", "")],
    "one-event-only": [("c.evHandler.Load()", "c.evHandler.Swap(nil)")],
    "clears-before-replacing": [("\tc.evHandler.Store(&eventHandler)", "\tc.evHandler.Store(nil)\n\tc.evHandler.Store(&eventHandler)")],
    "keeps-the-first-handler": [("c.evHandler.Store(&eventHandler)", "c.evHandler.CompareAndSwap(nil, &eventHandler)")],
    "puts-the-old-handler-back": [("c.evHandler.Load(); handler != nil {\n\t\t(*handler)(evt)", "c.evHandler.Swap(nil); handler != nil {\n\t\t(*handler)(evt)\n\t\tc.evHandler.Store(handler)")],
}
for a, b in CASES[sys.argv[1]]:
    assert s.count(a) == 1, a
    s = s.replace(a, b)
open(P, "w").write(s)
