#!/usr/bin/env bash
set -euo pipefail

package_name="$(node -p "require('./package.json').name")"
bootstrap_version="0.1.0"
error_file="$RUNNER_TEMP/npm-dist-tags-error.log"
tags_json=""

for attempt in {1..36}; do
  if tags_json="$(npm view "$package_name" dist-tags --json 2>"$error_file")"; then
    break
  fi

  if ! grep -Eq 'E404|404 Not Found' "$error_file"; then
    cat "$error_file" >&2
    exit 1
  fi

  if [[ "$attempt" -eq 36 ]]; then
    cat "$error_file" >&2
    echo "npm package tags did not become available within six minutes." >&2
    exit 1
  fi
  sleep 10
done

bootstrap_tag="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).bootstrap ?? "")' "$tags_json")"
if [[ "$bootstrap_tag" != "$bootstrap_version" ]]; then
  echo "Expected bootstrap to point to $bootstrap_version; found '$bootstrap_tag'." >&2
  exit 1
fi

latest_tag="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).latest ?? "")' "$tags_json")"
if [[ "$latest_tag" == "$bootstrap_version" ]]; then
  npm dist-tag rm "$package_name" latest
fi

tags_json="$(npm view "$package_name" dist-tags --json)"
node - "$tags_json" "$bootstrap_version" <<'NODE'
const [rawTags, bootstrapVersion] = process.argv.slice(2);
const tags = JSON.parse(rawTags);
if (tags.bootstrap !== bootstrapVersion || tags.latest === bootstrapVersion) {
  throw new Error(`Unexpected npm dist-tags after cleanup: ${JSON.stringify(tags)}`);
}
console.log(`Verified npm dist-tags: ${JSON.stringify(tags)}`);
NODE
