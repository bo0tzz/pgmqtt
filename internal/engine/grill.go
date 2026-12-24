package engine

// Probe seam for the #74 grill. Not for merging.
//
// grillFault, when set, is asked at named sites whether to fail there:
//
//	"resume"       resumeInflight, before its query
//	"claim-reply"  claimInflight, after its statement has committed
type grillFaultFunc func(site, clientID string) error

func (e *Engine) grillFaultAt(site, clientID string) error {
	if e.grillFault == nil {
		return nil
	}
	return e.grillFault(site, clientID)
}

// SetGrillFault installs the fault hook. Call it before Serve.
func (e *Engine) SetGrillFault(f func(site, clientID string) error) { e.grillFault = f }
