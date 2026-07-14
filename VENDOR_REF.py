# Pinned ref for scripts/vendor.sh
# Change this value and re-run vendor.sh when you want to update the backend.
# Use a tag (v2.1.0), branch (main), or full commit SHA for reproducibility.
# CI reads this file automatically via: ./scripts/vendor.sh --ref $(cat VENDOR_REF | grep -v '^#' | head -1)
main
