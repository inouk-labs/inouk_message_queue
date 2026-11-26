# -*- coding: utf-8 -*-
"""The pickup reads the imq_message time columns in UTC, whatever the session's time zone.

`planned_time` holds naive UTC: the worker writes `datetime.now() + retry_delay_s` in a
process Odoo runs in UTC. The worker's pickup queries and the READY count of imq-ctl compare
it with the clock, and the pickup stamps `start_time` from it. PostgreSQL reads a naive
timestamp compared with a zoned one in the session's time zone, which Odoo leaves to the
cluster, so these tests force that zone: on a cluster set to UTC the defect does not show.

The queries run on the test cursor, on a queue of their own, so that no message committed
in the database enters a count. Times are taken from `cr.now()`, the NOW() the queries read:
the class shares one transaction, whose NOW() can be well behind Python's clock. `get_message__pgsql` is not called: it opens a cursor of its
own and commits, outside the test's transaction and outside the zone the test sets.
"""

import datetime

from odoo.tests.common import TransactionCase, tagged

from odoo.addons.inouk_message_queue.api import enqueue
from odoo.addons.inouk_message_queue.cli.imq_ctl import (
    READY_COUNT_SQL_FIFO, READY_COUNT_SQL_STD)
from odoo.addons.inouk_message_queue.models.worker_pgsql import (
    PGSQL_GET_MESSAGE_SQL_fifo, PGSQL_GET_MESSAGE_SQL_std)


def _planned_time_probe_task(env, **kwargs):
    """Module-level callable used as an IMQ runnable in tests."""
    return True


@tagged('post_install', '-at_install')
class TestImqPlannedTimeZone(TransactionCase):

    def setUp(self):
        super().setUp()
        self.queue = self.env['imq.queue'].create(
            {'name': 'probe-planned-time-zone', 'provider': 'pgsql'})
        response = enqueue(_planned_time_probe_task, self.env,
                           _imq_queue_name=self.queue.name)
        self.message = self.env['imq.message'].browse(response['id'])

    def _set_session_time_zone(self, zone):
        """`SET LOCAL` holds until the end of the transaction; the ROLLBACK TO SAVEPOINT
        that closes every TransactionCase test cancels it."""
        self.env.cr.execute("SET LOCAL TimeZone = %s", (zone,))

    def _plan_in(self, seconds):
        """Write `planned_time` as the worker does, in naive UTC, `seconds` away from the
        NOW() the queries compare it with."""
        self.message.write({'planned_time': self.env.cr.now()
                            + datetime.timedelta(seconds=seconds)})
        self.env.flush_all()

    def _ready(self, sql):
        self.env.cr.execute(sql, (self.queue.id,))
        return self.env.cr.fetchone()[0]

    def _picked(self, sql):
        """Run a pickup query, untargeted as a polling worker runs it, then put the
        message back to 'pending' so that the next query sees it as it was."""
        self.env.cr.execute(sql, (self.queue.id, None, None, None))
        row = self.env.cr.fetchone()
        self.env.cr.execute(
            "UPDATE imq_message SET state = 'pending', start_time = NULL WHERE id = %s",
            (self.message.id,))
        self.env.invalidate_all()
        return bool(row)

    def _assert_due(self, expected, why):
        for label, sql in (('READY std', READY_COUNT_SQL_STD),
                           ('READY fifo', READY_COUNT_SQL_FIFO)):
            with self.subTest(label):
                self.assertEqual(self._ready(sql), int(expected), why)
        for label, sql in (('pickup std', PGSQL_GET_MESSAGE_SQL_std),
                           ('pickup fifo', PGSQL_GET_MESSAGE_SQL_fifo)):
            with self.subTest(label):
                self.assertEqual(self._picked(sql), expected, why)

    def test_a_retry_planned_ahead_waits_east_of_utc(self):
        """Read in Europe/Paris, a retry planned 300 s ahead would read as an hour or two
        past, and run at once: every retry delay shorter than the offset disappears."""
        self._set_session_time_zone('Europe/Paris')
        self._plan_in(300)
        self._assert_due(False, "a retry planned 300 s ahead is not due yet, "
                                "whatever the session's time zone")

    def test_a_retry_whose_time_has_come_runs_west_of_utc(self):
        """Read in America/New_York, a retry planned 300 s ago would read as hours ahead,
        and wait that long."""
        self._set_session_time_zone('America/New_York')
        self._plan_in(-300)
        self._assert_due(True, "a retry planned 300 s ago is due, "
                               "whatever the session's time zone")

    def test_the_pickup_stamps_start_time_in_utc(self):
        """`start_time` is naive UTC like every Odoo Datetime: written from a bare NOW(),
        it would be stored in the session's local time."""
        self._set_session_time_zone('Europe/Paris')
        self.env.cr.execute(PGSQL_GET_MESSAGE_SQL_std, (self.queue.id, None, None, None))
        self.assertTrue(self.env.cr.fetchone(), "the probe is pending and due")
        self.env.cr.execute("SELECT start_time FROM imq_message WHERE id = %s",
                            (self.message.id,))
        self.assertEqual(self.env.cr.fetchone()[0], self.env.cr.now(),
                         "start_time is stamped in UTC, whatever the session's time zone")
