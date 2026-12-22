#!/bin/bash
# Sourced by the driver scripts (prun.sh, the *_block.sh scripts, powerwatch.sh):
# the checks that depend on the machine the harness is driven from. It is not
# run on its own.
#
# The harness is driven from macOS or Linux. `pmset` exists only on macOS, so
# on any system without it, or where it fails, a check is "not made": the
# function says so in words and gives the reason. It never prints something that
# reads as "checked, found nothing". The wall-clock jump check in prun.sh needs
# no such tool and works everywhere; it stays the guard against a stalled driver.
#
# Every function uses only local variables, so sourcing this file adds no state
# to the caller. Functions write one line (or the sleeps) to stdout.

# driver_has_pmset: succeeds if pmset is on PATH.
driver_has_pmset() { command -v pmset >/dev/null 2>&1; }

# driver_power: the first line of `pmset -g ps` on macOS (what the settings files
# have always recorded), or why nothing could be recorded.
driver_power() {
  local out
  if ! driver_has_pmset; then
    echo "not recorded: pmset is not on this system (it exists only on macOS)"
    return 0
  fi
  if ! out=$(pmset -g ps 2>&1) || [ -z "$out" ]; then
    echo "not recorded: pmset -g ps failed or printed nothing"
    return 0
  fi
  printf '%s\n' "$out" | head -1
}

# driver_sleep_setting: the `sleep` line of `pmset -g` on macOS, or why nothing
# could be recorded.
driver_sleep_setting() {
  local out line
  if ! driver_has_pmset; then
    echo "not recorded: pmset is not on this system (it exists only on macOS)"
    return 0
  fi
  if ! out=$(pmset -g 2>&1) || [ -z "$out" ]; then
    echo "not recorded: pmset -g failed or printed nothing"
    return 0
  fi
  line=$(printf '%s\n' "$out" | grep -E '^ *sleep ' | cut -c1-100)
  if [ -z "$line" ]; then
    echo "not recorded: pmset -g has no sleep line"
    return 0
  fi
  printf '%s\n' "$line"
}

# driver_sleeps_in <start> <end>: the times the driver machine slept or dark-woke
# between two local timestamps in the form 'YYYY-MM-DD HH:MM:SS', which is the
# form pmset's log uses.
#   exit 0: the check was made. stdout is the sleeps, each followed by a comma,
#           or empty when there were none.
#   exit 1: the check was NOT made. stdout is the reason, in words. The caller
#           must not read that as "no sleep".
driver_sleeps_in() {
  local start=$1 end=$2 log
  if ! driver_has_pmset; then
    echo "pmset is not on this system (it exists only on macOS), so sleeps were not looked for"
    return 1
  fi
  if ! log=$(pmset -g log 2>&1) || [ -z "$log" ]; then
    echo "pmset -g log failed or printed nothing, so sleeps were not looked for"
    return 1
  fi
  printf '%s\n' "$log" | awk -v a="$start" -v b="$end" '/Entering Sleep|DarkWake from/ { t=$1" "$2; if (t>=a && t<=b) print t }' | tr '\n' ','
}

# driver_has_battery: succeeds on a Mac that reports an internal battery.
driver_has_battery() {
  local out
  driver_has_pmset || return 1
  out=$(pmset -g batt 2>&1) || return 1
  case $out in *InternalBattery*) return 0 ;; *) return 1 ;; esac
}
