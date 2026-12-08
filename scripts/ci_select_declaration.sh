#!/usr/bin/env bash
set -euo pipefail

base="${BASE_SHA:-}"
if ! [[ "$base" =~ ^[0-9a-f]{40}$ ]] || [[ "$base" == 0000000000000000000000000000000000000000 ]]; then
  base="$(git rev-parse HEAD^)"
fi

dir=""
regex=""
atom_err="one declaration per configuration atom is required"
output_flag="selected"
require_one="false"
require_file="false"
fail_on_main_drift=""
validate_cmd=""
validate_flag_style="after" # after: "<cmd> $config --validate-only", before: "<cmd> --validate-only $config", evidence: "<cmd> $config --evidence $path"
evidence_path=""
emit_config="true"
unittests=()
deps=()
fallback_find="false"
trigger_scripts=()

while (($# > 0)); do
  case "$1" in
    --dir) dir="$2"; shift 2 ;;
    --regex) regex="$2"; shift 2 ;;
    --atom-err) atom_err="$2"; shift 2 ;;
    --output-flag) output_flag="$2"; shift 2 ;;
    --require-one) require_one="true"; shift ;;
    --require-file) require_file="true"; shift ;;
    --fail-on-main-drift) fail_on_main_drift="$2"; shift 2 ;;
    --validate-cmd) validate_cmd="$2"; shift 2 ;;
    --validate-before) validate_flag_style="before"; shift ;;
    --evidence) validate_flag_style="evidence"; evidence_path="$2"; shift 2 ;;
    --no-config-output) emit_config="false"; shift ;;
    --fallback-find) fallback_find="true"; shift ;;
    --unittest) unittests+=("$2"); shift 2 ;;
    --dep) deps+=("$2"); shift 2 ;;
    --trigger-script) trigger_scripts+=("$2"); shift 2 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

mapfile -t declarations < <(git diff --name-only "$base" HEAD -- "$dir")

if [[ "$fallback_find" == true ]]; then
  scripts_changed=false
  if (( ${#trigger_scripts[@]} > 0 )) && ! git diff --quiet "$base" HEAD -- "${trigger_scripts[@]}"; then
    scripts_changed=true
  fi
  if (( ${#declarations[@]} == 0 )) && [[ "$scripts_changed" == false ]]; then
    exit 0
  fi
  if (( ${#declarations[@]} == 0 )); then
    mapfile -t declarations < <(find "$dir" -maxdepth 1 -type f -name '*.json' -print | sort)
  fi
fi

if [[ "$require_one" == true ]]; then
  (( ${#declarations[@]} == 1 )) || { echo "$atom_err" >&2; exit 1; }
else
  if (( ${#declarations[@]} > 1 )); then
    echo "$atom_err" >&2
    exit 1
  fi
  if (( ${#declarations[@]} == 0 )); then
    exit 0
  fi
fi

config="${declarations[0]}"
if [[ -n "$regex" ]]; then
  [[ "$config" =~ $regex ]]
fi
if [[ "$require_file" == true ]]; then
  test -f "$config"
fi

if (( ${#deps[@]} > 0 )) || [[ -n "$fail_on_main_drift" ]]; then
  git fetch origin main
  if ! git diff --quiet HEAD origin/main -- "$config" "${deps[@]}"; then
    if [[ -n "$fail_on_main_drift" ]]; then
      echo "$fail_on_main_drift"
      exit 1
    fi
    exit 0
  fi
fi

if (( ${#unittests[@]} > 0 )); then
  python3 -m unittest "${unittests[@]}"
fi

if [[ -n "$validate_cmd" ]]; then
  case "$validate_flag_style" in
    before) python3 -m "$validate_cmd" --validate-only "$config" ;;
    evidence) python3 -m "$validate_cmd" "$config" --evidence "$evidence_path" ;;
    *) python3 -m "$validate_cmd" "$config" --validate-only ;;
  esac
fi

if [[ "$emit_config" == true ]]; then
  echo "config=$config" >> "$GITHUB_OUTPUT"
fi
echo "$output_flag=true" >> "$GITHUB_OUTPUT"
