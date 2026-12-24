package prometheus

// Known reports whether the adapter has a series for the engine's metric called name.
func Known(name string) bool { _, ok := table[name]; return ok }
