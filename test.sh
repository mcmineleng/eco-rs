#!/bin/sh
set -eu

case "${1:-}" in
  md|mkdir)
    sudo mkdir -p /run/qxeco
    sudo chown "$(id -un):$(id -gn)" /run/qxeco
    echo "已创建 /run/qxeco (所有者: $(id -un))"
    exit 0
    ;;
esac

# 默认 debug,传 -r 用 release
profile=debug
if [ "${1:-}" = "-r" ]; then
  profile=release
  shift
fi

binary="$PWD/target/$profile/qxeco"

if [ ! -x "$binary" ]; then
  echo "error: 找不到可执行文件: $binary" >&2
  exit 1
fi

exec env -C test_data "$binary" "$@"
