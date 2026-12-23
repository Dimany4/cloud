package pubsub

import (
	"crypto/tls"

	"github.com/nats-io/nats.go"

	cloudzt "hanzo.ai/cloud/sdk/zt"
)

// prepareZTURL delegates to the single canonical sdk/zt.PreparePubSubURL helper
// and wraps its hanzozt CustomDialer as a nats.Option.
func prepareZTURL(rawURL string, tlsCfg *tls.Config) (string, nats.Option) {
	dialURL, dialer := cloudzt.PreparePubSubURL(rawURL, tlsCfg)
	if dialer == nil {
		return dialURL, nil
	}
	dialOpt := nats.SetCustomDialer(dialer)
	skipOpt := nats.SkipHostLookup()
	return dialURL, func(o *nats.Options) error {
		if err := dialOpt(o); err != nil {
			return err
		}
		return skipOpt(o)
	}
}
