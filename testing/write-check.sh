#!/bin/bash
# write-check.sh — Check that no confirmed write is lost, and measure how long writes pause.
#
# A pod inserts rows through the listener and records every id SQL Server confirmed.
# The report compares those ids with the rows on the current primary.
#
#   ./testing/write-check.sh start
#   ./testing/test-b-unplanned-stub.sh       # or any other test
#   ./testing/write-check.sh report test-b   # exit code 1 if a confirmed write is missing
#   ./testing/write-check.sh stop
set -uo pipefail
source "$(dirname "$0")/lib-ag.sh"

case "${1:-}" in
    start)  write_check_start; echo "Writing to $DB.dbo.write_check" ;;
    report) write_check_report "${2:-manual}"; no_writes_lost ;;
    stop)   write_check_stop ;;
    *)      echo "Usage: $0 start | report [name] | stop"; exit 2 ;;
esac
