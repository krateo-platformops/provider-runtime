package reconciler

import "context"

// lateInitField is what a provider that late-initializes does in Observe: it
// fills a spec field the user left empty. Reporting ResourceLateInitialized
// without changing anything writes nothing (an empty difference sends no
// Update), so a test of the late-initialization write must change a field.
func lateInitField(_ context.Context, w *Widget) { w.Spec.Wanted = "late-initialized" }
