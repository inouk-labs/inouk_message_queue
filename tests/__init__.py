# Test modules for IMQ Workers v3
# 
# This package contains all test files for the IMQ Workers v3 implementation.
# Tests are organized by implementation phase and functionality.

from .test_phase1_simple import main as run_phase1_tests

from . import test_stats_axes
from . import test_requesting_user_tristate
from . import test_purge_retention
from . import test_dedup_window
from . import test_console_capture_teardown
from . import test_notification_routing
from . import test_registry_signaling
from . import test_failure_outcome_notification
from . import test_task_status_outcome
from . import test_slack_teams_escaping
from . import test_planned_time_zone

__all__ = ['run_phase1_tests']