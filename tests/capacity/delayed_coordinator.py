"""Run the test coordinator with a simulated response delay."""

import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import coordinator


reply = coordinator.Handler._reply


def delayed_reply(self, status, value):
    time.sleep(int(os.environ["FIESTA_TEST_DELAY_MS"]) / 1000)
    reply(self, status, value)


coordinator.Handler._reply = delayed_reply
coordinator.main()
