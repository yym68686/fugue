package appmail

import (
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestSchedulerMetricsExposeObservedMailState(t *testing.T) {
	var scheduler Scheduler
	scheduler.observation.Store(&schedulerObservation{Seeded: true, Provider: true, Checked: time.Unix(1000, 0), ProviderRead: time.Unix(995, 0)})
	var output strings.Builder
	scheduler.WriteMetrics(&output)
	for _, want := range []string{
		"fugue_controller_app_mail_seed_complete 1.000000\n",
		"fugue_controller_app_mail_provider_config_ready 1.000000\n",
		"fugue_controller_app_mail_executor_owner 0.000000\n",
		"fugue_controller_app_mail_last_check_timestamp_seconds 1000.000000\n",
		"fugue_controller_app_mail_provider_read_timestamp_seconds 995.000000\n",
	} {
		testkit.Requiref(t, strings.Contains(output.String(), want), "missing %q from %s", want, output.String())
	}
}
