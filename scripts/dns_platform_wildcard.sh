dns_platform_wildcard_add() {
  "${FUGUE_WILDCARD_PYTHON}" -B "${FUGUE_WILDCARD_PROGRAM}" --hook add "$1" "$2"
}

dns_platform_wildcard_rm() {
  "${FUGUE_WILDCARD_PYTHON}" -B "${FUGUE_WILDCARD_PROGRAM}" --hook remove "$1" "$2"
}
