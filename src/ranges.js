/** 把离散的单调序号合并成闭区间，例如 [1,2,3,7,8] -> [{from:1,to:3},{from:7,to:8}]。 */
export function mergeRanges(seqs) {
  const sorted = [...new Set(seqs)].sort((a, b) => a - b);
  const ranges = [];
  for (const seq of sorted) {
    const last = ranges[ranges.length - 1];
    if (last && seq === last.to + 1) {
      last.to = seq;
    } else {
      ranges.push({ from: seq, to: seq });
    }
  }
  return ranges;
}

export function describeRanges(ranges) {
  return ranges.map((range) =>
    range.from === range.to ? `${range.from}` : `${range.from}-${range.to}`,
  );
}
