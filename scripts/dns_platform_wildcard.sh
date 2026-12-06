dns_platform_wildcard_add() {
  (cd "${FUGUE_WILDCARD_CHECKOUT}" && "${FUGUE_WILDCARD_PYTHON}" -B -m scripts.renew_platform_wildcard --hook add "$1" "$2")
}

dns_platform_wildcard_rm() {
  (cd "${FUGUE_WILDCARD_CHECKOUT}" && "${FUGUE_WILDCARD_PYTHON}" -B -m scripts.renew_platform_wildcard --hook remove "$1" "$2")
}
