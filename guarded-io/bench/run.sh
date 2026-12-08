#!/bin/sh
# 使い方: bench/run.sh [出力ファイル]   各条件を 3 回走らせて、中央値(往復/秒)を表にする。
bin=$(cabal list-bin guarded-bench)
out=${1:-/dev/stdout}
for n in 1 4 16; do
  for pairs in 1 16 256; do
    rounds=$((200000 / pairs)); [ $rounds -gt 30000 ] && rounds=30000
    line="N=$n pairs=$pairs"
    for mode in mio compat guard; do
      med=$(for i in 1 2 3; do $bin $mode $pairs $rounds +RTS -N$n | awk '{print $4}'; done | sort -n | sed -n 2p)
      line="$line $mode=$med"
    done
    echo "$line"
  done
done > $out
