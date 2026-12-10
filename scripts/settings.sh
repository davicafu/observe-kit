#!/usr/bin/env bash
# Usage: settings.sh <name> <value> [<name> <value>...]
# Sets rule and SLO settings in audit.settings; the latest insert wins.
. "$(dirname "$0")/lib.sh"

[ $# -gt 0 ] && [ $(($# % 2)) -eq 0 ] || fail "usage: settings.sh <name> <value> [<name> <value>...]"
values=""
while [ $# -gt 0 ]; do
	case $1 in *[!a-z_]*) fail "invalid setting name '$1'" ;; esac
	case $2 in '' | *[!0-9]*) fail "value of $1 must be a whole number" ;; esac
	values="$values${values:+, }('$1', $2)"
	shift 2
done
ch "INSERT INTO audit.settings (name, value) VALUES $values" </dev/null
ch "SELECT name, argMax(value, updated_at) FROM audit.settings GROUP BY name ORDER BY name"
