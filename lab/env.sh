#!/usr/bin/env bash
# Source this file; executing it in a child shell cannot change the caller's cwd.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  echo 'Use: source /path/to/croc5-study-kit/lab/env.sh sender|receiver' >&2
  exit 1
fi
case "${1:-}" in sender|receiver) ;; *) echo 'Role must be sender or receiver' >&2; return 1;; esac
export KIT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
export XDG_CONFIG_HOME="$KIT/work/config-$1"
export CROC_CONFIG_DIR="$XDG_CONFIG_HOME/croc"
export PATH="$KIT/bin:$PATH"
unset CROC_SECRET
mkdir -p "$KIT/work/$1" "$XDG_CONFIG_HOME"
cd -- "$KIT/work/$1"
printf 'Role: %s\nWorking directory: %s\n' "$1" "$PWD"
