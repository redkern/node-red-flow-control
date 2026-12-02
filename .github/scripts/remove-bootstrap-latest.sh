#!/usr/bin/env bash
set -euo pipefail

package_name="$(node -p "require('./package.json').name")"
bootstrap_version="0.1.0"
tags_json="$(npm view "$package_name" dist-tags --json)"

tag_value() {
  node -e '
    const result = JSON.parse(process.argv[1]);
    const tags = Array.isArray(result) ? result[0] : result;
    process.stdout.write(tags?.[process.argv[2]] ?? "");
  ' "$tags_json" "$1"
}

bootstrap_tag="$(tag_value bootstrap)"
if [[ "$bootstrap_tag" != "$bootstrap_version" ]]; then
  echo "Expected bootstrap to point to $bootstrap_version; found '$bootstrap_tag'." >&2
  exit 1
fi

latest_tag="$(tag_value latest)"
if [[ "$latest_tag" == "$bootstrap_version" ]]; then
  env -u NODE_AUTH_TOKEN npm dist-tag rm "$package_name" latest
fi

tags_json="$(npm view "$package_name" dist-tags --json)"
node - "$tags_json" "$bootstrap_version" <<'NODE'
const [rawTags, bootstrapVersion] = process.argv.slice(2);
const result = JSON.parse(rawTags);
const tags = Array.isArray(result) ? result[0] : result;
if (tags.bootstrap !== bootstrapVersion || tags.latest === bootstrapVersion) {
  throw new Error(`Unexpected npm dist-tags after cleanup: ${JSON.stringify(tags)}`);
}
console.log(`Verified npm dist-tags: ${JSON.stringify(tags)}`);
NODE
