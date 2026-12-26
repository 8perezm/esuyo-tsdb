use super::*;

pub(super) fn kern_sum_long<F: Fn(usize) -> Option<Result<i128>>>(
    get: F,
    is_avg: bool,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        // Ungrouped: accumulate in locals, store once.
        let mut sum: i128 = 0;
        let mut count: u64 = 0;
        for i in 0..len {
            if !kept(mask, i) {
                continue;
            }
            if let Some(v) = get(i) {
                sum = sum.checked_add(v?).ok_or_else(|| overflow_msg(is_avg))?;
                count += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s.checked_add(sum).ok_or_else(|| overflow_msg(is_avg))?;
                *n += count;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            let v = v?;
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                    *s = s.checked_add(v).ok_or_else(|| overflow_msg(is_avg))?;
                    *n += 1;
                }
                _ => return Err(internal_err("integer sum accumulator mismatch")),
            }
        }
    }
    Ok(())
}

pub(super) fn kern_sum_float<F: Fn(usize) -> Option<Result<f64>>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let mut sum = CompensatedSum::default();
        let mut count: u64 = 0;
        for i in 0..len {
            if !kept(mask, i) {
                continue;
            }
            if let Some(v) = get(i) {
                sum.push(v?);
                count += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(sum);
                *n += count;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            let v = v?;
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                    s.push(v);
                    *n += 1;
                }
                _ => return Err(internal_err("float sum accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Typed weighted kernel for `wavg`/`vwap`/`weighted_sum` over
/// float/real/integer columns. Accumulates `sum(w*v)` and `sum(w)` in f64
/// in row order, exactly like `FinAggState::Weighted`; partials merge in
/// task order, so the result is identical at any thread count. Pairs with
/// a NULL/NaN operand are skipped.
pub(super) fn kern_wfloat(
    weight: &ArgCol<'_>,
    value: &ArgCol<'_>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        // Ungrouped: hoist the column match out of the loop and keep the
        // accumulators in registers, as the other slice kernels do.
        let (mut swv, mut sw, mut n) = (CompensatedSum::default(), CompensatedSum::default(), 0u64);
        match (weight, value) {
            (ArgCol::F(x), ArgCol::F(y)) => {
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    if let (Some(w), Some(v)) = (x.get(i), y.get(i)) {
                        swv.push(w * v);
                        sw.push(w);
                        n += 1;
                    }
                }
            }
            (ArgCol::F(x), ArgCol::I(y)) => {
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    if let (Some(w), Some(v)) = (x.get(i), y.get(i)) {
                        swv.push(w * v as f64);
                        sw.push(w);
                        n += 1;
                    }
                }
            }
            (ArgCol::I(x), ArgCol::F(y)) => {
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    if let (Some(w), Some(v)) = (x.get(i), y.get(i)) {
                        swv.push(w as f64 * v);
                        sw.push(w as f64);
                        n += 1;
                    }
                }
            }
            (ArgCol::I(x), ArgCol::I(y)) => {
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    if let (Some(w), Some(v)) = (x.get(i), y.get(i)) {
                        swv.push(w as f64 * v as f64);
                        sw.push(w as f64);
                        n += 1;
                    }
                }
            }
            _ => {
                for i in 0..len {
                    if !kept(mask, i) {
                        continue;
                    }
                    if let (Some(w), Some(v)) = (wf_val(weight, i), wf_val(value, i)) {
                        swv.push(w * v);
                        sw.push(w);
                        n += 1;
                    }
                }
            }
        }
        match acc_at(accs, di)? {
            Acc::WFloat {
                swv: dswv,
                sw: dsw,
                n: dn,
                ..
            } => {
                dswv.merge(swv);
                dsw.merge(sw);
                *dn += n;
            }
            _ => return Err(internal_err("weighted float accumulator mismatch")),
        }
        return Ok(());
    }
    let gids = gids.unwrap_or(&[]);
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let (Some(w), Some(v)) = (wf_val(weight, i), wf_val(value, i)) {
            match acc_at(accs, gid_at(Some(gids), i) * stride + di)? {
                Acc::WFloat {
                    swv: dswv,
                    sw: dsw,
                    n: dn,
                    ..
                } => {
                    dswv.push(w * v);
                    dsw.push(w);
                    *dn += 1;
                }
                _ => return Err(internal_err("weighted float accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Direct float-slice sum (no per-row enum dispatch). Ungrouped and
/// unfiltered uses four independent accumulators: LLVM will not
/// reassociate a single FP reduction without fast-math, so the four
/// lanes are what break the dependency chain.
pub(super) fn kern_sum_float_slice(
    slice: &[f64],
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
        );
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let (chunks, remainder) = slice.as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if !rel_float_is_null(a) {
                s0.push(a);
                n0 += 1;
            }
            if !rel_float_is_null(b) {
                s1.push(b);
                n1 += 1;
            }
            if !rel_float_is_null(c) {
                s2.push(c);
                n2 += 1;
            }
            if !rel_float_is_null(d) {
                s3.push(d);
                n3 += 1;
            }
        }
        for &v in remainder {
            if !rel_float_is_null(v) {
                s0.push(v);
                n0 += 1;
            }
        }
        s0.merge(s1);
        s0.merge(s2);
        s0.merge(s3);
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(s0);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    if gids.is_none() {
        if let MaskPred::Deleted(state, base) = mask {
            // Tombstone-only full scan: keep the four-lane unrolled
            // reduction so adding one cache-resident bitmap test per row
            // stays within the §3.5 ≤1.2× budget at 50% deleted. The
            // select is branchless (tombstone outcomes are data-random).
            let s = &slice[..len.min(slice.len())];
            let (mut s0, mut s1, mut s2, mut s3) = (
                CompensatedSum::default(),
                CompensatedSum::default(),
                CompensatedSum::default(),
                CompensatedSum::default(),
            );
            let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
            // Word-at-a-time (design section 19 full-scan budget):
            // one bitmap word covers 64 rows. Tombstone-free words
            // run the unmodified 4-lane reduction over the block,
            // fully tombstoned words are skipped without touching
            // the column, and mixed words take branchless selects
            // from bits held in a register. Block starts are
            // multiples of 64 locally, so the four lanes keep the
            // exact global-position assignment of the unfiltered
            // kernel.
            let mut i = 0usize;
            while i < s.len() {
                let blen = (s.len() - i).min(64);
                let bmask = deleted_block_mask(blen);
                let word = state.deleted_word(*base + i) & bmask;
                if word == 0 {
                    let (chunks, remainder) = s[i..i + blen].as_chunks::<4>();
                    for &[a, b, c, d] in chunks {
                        if !rel_float_is_null(a) {
                            s0.push(a);
                            n0 += 1;
                        }
                        if !rel_float_is_null(b) {
                            s1.push(b);
                            n1 += 1;
                        }
                        if !rel_float_is_null(c) {
                            s2.push(c);
                            n2 += 1;
                        }
                        if !rel_float_is_null(d) {
                            s3.push(d);
                            n3 += 1;
                        }
                    }
                    for &v in remainder {
                        if !rel_float_is_null(v) {
                            s0.push(v);
                            n0 += 1;
                        }
                    }
                } else if word == bmask {
                    // every row in the block is tombstoned: skip
                } else {
                    let mut w = word;
                    let mut j = i;
                    let end = i + blen;
                    while j + 4 <= end {
                        let va = (w & 1) == 0 && !rel_float_is_null(s[j]);
                        let vb = ((w >> 1) & 1) == 0 && !rel_float_is_null(s[j + 1]);
                        let vc = ((w >> 2) & 1) == 0 && !rel_float_is_null(s[j + 2]);
                        let vd = ((w >> 3) & 1) == 0 && !rel_float_is_null(s[j + 3]);
                        s0.push(if va { s[j] } else { 0.0 });
                        s1.push(if vb { s[j + 1] } else { 0.0 });
                        s2.push(if vc { s[j + 2] } else { 0.0 });
                        s3.push(if vd { s[j + 3] } else { 0.0 });
                        n0 += u64::from(va);
                        n1 += u64::from(vb);
                        n2 += u64::from(vc);
                        n3 += u64::from(vd);
                        w >>= 4;
                        j += 4;
                    }
                    while j < end {
                        let ok = (w & 1) == 0 && !rel_float_is_null(s[j]);
                        s0.push(if ok { s[j] } else { 0.0 });
                        n0 += u64::from(ok);
                        w >>= 1;
                        j += 1;
                    }
                }
                i += blen;
            }
            s0.merge(s1);
            s0.merge(s2);
            s0.merge(s3);
            match acc_at(accs, di)? {
                Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                    s.merge(s0);
                    *n += n0 + n1 + n2 + n3;
                }
                _ => return Err(internal_err("float sum accumulator mismatch")),
            }
            return Ok(());
        }
    }
    if gids.is_none() {
        if let MaskPred::PredDeleted(pred, state, base) = mask {
            // Fused-filtered sum under tombstones, word-at-a-time:
            // tombstone-free blocks run the plain filtered loop
            // over the block, fully tombstoned blocks are skipped,
            // mixed blocks AND the predicate with the word's bits.
            // Sequential accumulation order matches the generic
            // filtered loop below (skipped rows contribute no add).
            let s_limit = len.min(slice.len());
            let mut sum = CompensatedSum::default();
            let mut count: u64 = 0;
            let mut i = 0usize;
            while i < s_limit {
                let blen = (s_limit - i).min(64);
                let bmask = deleted_block_mask(blen);
                let word = state.deleted_word(*base + i) & bmask;
                if word == bmask {
                    // every row in the block is tombstoned: skip
                } else if word == 0 {
                    for (off, &v) in slice[i..i + blen].iter().enumerate() {
                        let valid = pred.test(i + off) && !rel_float_is_null(v);
                        sum.push(if valid { v } else { 0.0 });
                        count += u64::from(valid);
                    }
                } else {
                    for j in 0..blen {
                        let idx = i + j;
                        let v = slice[idx];
                        let valid =
                            ((word >> j) & 1) == 0 && pred.test(idx) && !rel_float_is_null(v);
                        sum.push(if valid { v } else { 0.0 });
                        count += u64::from(valid);
                    }
                }
                i += blen;
            }
            // Rows beyond the slice can never contribute a non-NULL
            // term, matching the generic loop's NaN fallback.
            match acc_at(accs, di)? {
                Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                    s.merge(sum);
                    *n += count;
                }
                _ => return Err(internal_err("float sum accumulator mismatch")),
            }
            return Ok(());
        }
    }
    if gids.is_none() && !mask.is_all() {
        // Filtered ungrouped sum: local accumulator, one store, and a
        // branchless select (filter outcomes are data-random, so a
        // per-row branch would mispredict constantly).
        let mut sum = CompensatedSum::default();
        let mut count: u64 = 0;
        for i in 0..len {
            let v = slice.get(i).copied().unwrap_or(f64::NAN);
            let valid = mask.test(i) && !rel_float_is_null(v);
            sum.push(if valid { v } else { 0.0 });
            count += u64::from(valid);
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(sum);
                *n += count;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if !rel_float_is_null(v) => v,
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.push(v);
                *n += 1;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Direct `Option<f64>`-slice sum (the `FloatVec` shape produced by
/// arithmetic expressions such as `px * mult`): same four-lane /
/// branchless structure as `kern_sum_float_slice`, without per-row
/// closure/enum dispatch. `Some(NaN)` counts as NULL, matching
/// `F64Col::get` for the `Opt` flavour.
pub(super) fn kern_sum_float_opt(
    slice: &[Option<f64>],
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
        );
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let lim = len.min(slice.len());
        let (chunks, remainder) = slice[..lim].as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if let Some(v) = a {
                s0.push(v);
                n0 += 1;
            }
            if let Some(v) = b {
                s1.push(v);
                n1 += 1;
            }
            if let Some(v) = c {
                s2.push(v);
                n2 += 1;
            }
            if let Some(v) = d {
                s3.push(v);
                n3 += 1;
            }
        }
        for &o in remainder {
            if let Some(v) = o {
                s0.push(v);
                n0 += 1;
            }
        }
        s0.merge(s1);
        s0.merge(s2);
        s0.merge(s3);
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(s0);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    if gids.is_none() && !mask.is_all() {
        let mut sum = CompensatedSum::default();
        let mut count: u64 = 0;
        for i in 0..len {
            let v = slice.get(i).copied().flatten().unwrap_or(0.0);
            let valid = mask.test(i) && slice.get(i).copied().flatten().is_some();
            sum.push(if valid { v } else { 0.0 });
            count += u64::from(valid);
        }
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(sum);
                *n += count;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i).copied().flatten() {
            Some(v) => v,
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.push(v);
                *n += 1;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Fused float `sum(a * b)` over two zipped slices (the aggregate
/// argument is a bare `col * col` multiply): reduces in place without
/// materialising the product vector. Storage-NaN operands are NULL;
/// computed NaN products (`inf * 0`) enter the sum, and finite-input
/// overflow errors 22003, matching the generic path.
pub(super) fn kern_sum_float_mul_slice(
    x: &[f64],
    y: &[f64],
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    #[inline(always)]
    fn prod(p: f64, q: f64) -> Result<Option<f64>> {
        // Storage-slice NaN operands are the NULL sentinel. A computed
        // NaN product (Inf * 0) is a genuine sum input, and finite
        // overflow to ±Inf is a 22003 error (PostgreSQL semantics).
        if p.is_nan() || q.is_nan() {
            return Ok(None);
        }
        Ok(Some(crate::sql::expr::check_float_overflow(p * q, p, q)?))
    }
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
        );
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let lim = len.min(x.len()).min(y.len());
        let (xc, xr) = x[..lim].as_chunks::<4>();
        let (yc, _) = y[..lim].as_chunks::<4>();
        for (xs, ys) in xc.iter().zip(yc.iter()) {
            if let Some(v) = prod(xs[0], ys[0])? {
                s0.push(v);
                n0 += 1;
            }
            if let Some(v) = prod(xs[1], ys[1])? {
                s1.push(v);
                n1 += 1;
            }
            if let Some(v) = prod(xs[2], ys[2])? {
                s2.push(v);
                n2 += 1;
            }
            if let Some(v) = prod(xs[3], ys[3])? {
                s3.push(v);
                n3 += 1;
            }
        }
        for (&p, &q) in xr.iter().zip(y[lim - xr.len()..lim].iter()) {
            if let Some(v) = prod(p, q)? {
                s0.push(v);
                n0 += 1;
            }
        }
        s0.merge(s1);
        s0.merge(s2);
        s0.merge(s3);
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(s0);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match (x.get(i).copied(), y.get(i).copied()) {
            (Some(p), Some(q)) => match prod(p, q)? {
                Some(v) => v,
                None => continue,
            },
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.push(v);
                *n += 1;
            }
            _ => return Err(internal_err("float sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Direct i64-slice sum (sentinels are NULL).
pub(super) fn kern_sum_long_slice(
    slice: &[i64],
    is_avg: bool,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        // Adversarial review: honour `len` — the ungrouped branch
        // previously summed the whole slice even if the caller
        // passed a longer buffer than the chunk length.
        let (chunks, remainder) = slice[..len.min(slice.len())].as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if a != LONG_NULL {
                s0 += i128::from(a);
                n0 += 1;
            }
            if b != LONG_NULL {
                s1 += i128::from(b);
                n1 += 1;
            }
            if c != LONG_NULL {
                s2 += i128::from(c);
                n2 += 1;
            }
            if d != LONG_NULL {
                s3 += i128::from(d);
                n3 += 1;
            }
        }
        for &v in remainder {
            if v != LONG_NULL {
                s0 += i128::from(v);
                n0 += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s
                    .checked_add((s0 + s1) + (s2 + s3))
                    .ok_or_else(|| overflow_msg(is_avg))?;
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    if gids.is_none() {
        if let MaskPred::Deleted(state, base) = mask {
            // Tombstone-only sum, word-at-a-time (design section
            // 19): tombstone-free blocks run the unmodified 4-lane
            // i64 reduction, fully tombstoned blocks are skipped,
            // mixed blocks mask by register bits. i128 addition is
            // associative here (a chunk is far too short to
            // overflow), so lane regrouping cannot change the sum.
            let lim = len.min(slice.len());
            let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
            let mut count: u64 = 0;
            let mut i = 0usize;
            while i < lim {
                let blen = (lim - i).min(64);
                let bmask = deleted_block_mask(blen);
                let word = state.deleted_word(*base + i) & bmask;
                if word == 0 {
                    let (chunks, remainder) = slice[i..i + blen].as_chunks::<4>();
                    for &[a, b, c, d] in chunks {
                        if a != LONG_NULL {
                            s0 += i128::from(a);
                            count += 1;
                        }
                        if b != LONG_NULL {
                            s1 += i128::from(b);
                            count += 1;
                        }
                        if c != LONG_NULL {
                            s2 += i128::from(c);
                            count += 1;
                        }
                        if d != LONG_NULL {
                            s3 += i128::from(d);
                            count += 1;
                        }
                    }
                    for &v in remainder {
                        if v != LONG_NULL {
                            s0 += i128::from(v);
                            count += 1;
                        }
                    }
                } else if word == bmask {
                    // every row in the block is tombstoned: skip
                } else {
                    let mut sum: i128 = 0;
                    for j in 0..blen {
                        let v = slice[i + j];
                        let valid = ((word >> j) & 1) == 0 && v != LONG_NULL;
                        sum += i128::from(v) & -i128::from(valid);
                        count += u64::from(valid);
                    }
                    s0 += sum;
                }
                i += blen;
            }
            match acc_at(accs, di)? {
                Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                    *s = s
                        .checked_add((s0 + s1) + (s2 + s3))
                        .ok_or_else(|| overflow_msg(is_avg))?;
                    *n += count;
                }
                _ => return Err(internal_err("integer sum accumulator mismatch")),
            }
            return Ok(());
        }
        if let MaskPred::PredDeleted(pred, state, base) = mask {
            // Fused-filtered i64 sum under tombstones, word-at-a-
            // time: tombstone-free blocks take the specialised
            // zipped helpers over the block window, fully
            // tombstoned blocks are skipped, mixed blocks AND the
            // predicate with the word's bits.
            let lim = len.min(slice.len());
            let mut sum: i128 = 0;
            let mut count: u64 = 0;
            let mut i = 0usize;
            while i < lim {
                let blen = (lim - i).min(64);
                let bmask = deleted_block_mask(blen);
                let word = state.deleted_word(*base + i) & bmask;
                if word == bmask {
                    // every row in the block is tombstoned: skip
                } else if word == 0 {
                    match sum_long_fused_window(pred, &slice[i..i + blen], i) {
                        Some((s, n)) => {
                            sum += s;
                            count += n;
                        }
                        None => {
                            for (off, &v) in slice[i..i + blen].iter().enumerate() {
                                let valid = pred.test(i + off) && v != LONG_NULL;
                                sum += i128::from(v) & -i128::from(valid);
                                count += u64::from(valid);
                            }
                        }
                    }
                } else {
                    for j in 0..blen {
                        let idx = i + j;
                        let v = slice[idx];
                        let valid = ((word >> j) & 1) == 0 && pred.test(idx) && v != LONG_NULL;
                        sum += i128::from(v) & -i128::from(valid);
                        count += u64::from(valid);
                    }
                }
                i += blen;
            }
            match acc_at(accs, di)? {
                Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                    *s = s.checked_add(sum).ok_or_else(|| overflow_msg(is_avg))?;
                    *n += count;
                }
                _ => return Err(internal_err("integer sum accumulator mismatch")),
            }
            return Ok(());
        }
    }
    if gids.is_none() && !mask.is_all() {
        // Fused single-comparison filters get a dedicated zipped loop
        // (operator matched once, outside the row loop); everything
        // else goes through the generic masked loop below. Plain i128
        // adds cannot overflow here: at most `len` i64-magnitude terms
        // (len is a chunk length).
        let specialised: Option<(i128, u64)> = match mask {
            MaskPred::Pred(FusedPred::CmpF64(px, Some(c), op)) => {
                sum_long_f64_const_filtered(slice, px, *c, *op)
            }
            MaskPred::Pred(FusedPred::CmpI64(px, Some(c), op)) => match op {
                BinaryOp::Eq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v == *c
                })),
                BinaryOp::NotEq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v != *c
                })),
                BinaryOp::Lt => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v < *c
                })),
                BinaryOp::LtEq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v <= *c
                })),
                BinaryOp::Gt => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v > *c
                })),
                BinaryOp::GtEq => Some(sum_long_i64_filtered(slice, px, |v| {
                    v != LONG_NULL && v >= *c
                })),
                _ => None,
            },
            MaskPred::Pred(FusedPred::SymCmp(px, kind, negated)) => {
                Some(sum_long_sym_filtered(slice, px, *kind, *negated))
            }
            _ => None,
        };
        let (mut sum, mut count) = (0i128, 0u64);
        if let Some((s, n)) = specialised {
            sum = s;
            count = n;
        } else {
            for i in 0..len {
                let v = slice.get(i).copied().unwrap_or(LONG_NULL);
                let valid = mask.test(i) && v != LONG_NULL;
                sum += i128::from(v) & -i128::from(valid);
                count += u64::from(valid);
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s.checked_add(sum).ok_or_else(|| overflow_msg(is_avg))?;
                *n += count;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if v != LONG_NULL => i128::from(v),
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s.checked_add(v).ok_or_else(|| overflow_msg(is_avg))?;
                *n += 1;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Narrow (smallint/integer) slice sum: the ungrouped/unfiltered case
/// uses the same four widened i128 partials as `kern_sum_long_slice`;
/// grouped/masked shapes reuse the generic checked loop (§9.3).
pub(super) fn kern_sum_narrow_slice<T: Copy + PartialEq + Into<i128>>(
    slice: &[T],
    null: T,
    is_avg: bool,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        // Honour `len` (see `kern_sum_long_slice`).
        let (chunks, remainder) = slice[..len.min(slice.len())].as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if a != null {
                s0 += a.into();
                n0 += 1;
            }
            if b != null {
                s1 += b.into();
                n1 += 1;
            }
            if c != null {
                s2 += c.into();
                n2 += 1;
            }
            if d != null {
                s3 += d.into();
                n3 += 1;
            }
        }
        for &v in remainder {
            if v != null {
                s0 += v.into();
                n0 += 1;
            }
        }
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) | Acc::AvgLong(s, n) => {
                *s = s
                    .checked_add((s0 + s1) + (s2 + s3))
                    .ok_or_else(|| overflow_msg(is_avg))?;
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("integer sum accumulator mismatch")),
        }
        return Ok(());
    }
    kern_sum_long(
        |i| {
            slice
                .get(i)
                .copied()
                .filter(|&v| v != null)
                .map(|v| Ok(v.into()))
        },
        is_avg,
        accs,
        di,
        stride,
        gids,
        mask,
        len,
    )
}

/// Typed fixed-tier numeric sum over an 8-byte coefficient slice.
/// Ungrouped/unfiltered uses four `i128` lanes (a chunk of `i64`
/// coefficients cannot overflow them); masked ungrouped is
/// branchless; grouped scatters per row through the checked
/// same-scale push (promotion to `Decimal` only on overflow).
pub(super) fn kern_sum_num8_slice(
    slice: &[i64],
    scale: i32,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() && mask.is_all() {
        let lim = len.min(slice.len());
        let s = &slice[..lim];
        let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let (chunks, remainder) = s.as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            if a != NUMERIC8_NULL {
                s0 += i128::from(a);
                n0 += 1;
            }
            if b != NUMERIC8_NULL {
                s1 += i128::from(b);
                n1 += 1;
            }
            if c != NUMERIC8_NULL {
                s2 += i128::from(c);
                n2 += 1;
            }
            if d != NUMERIC8_NULL {
                s3 += i128::from(d);
                n3 += 1;
            }
        }
        for &v in remainder {
            if v != NUMERIC8_NULL {
                s0 += i128::from(v);
                n0 += 1;
            }
        }
        let st = num_sum_state_at(accs, di)?;
        return num_sum_add_total(st, (s0 + s1) + (s2 + s3), scale, n0 + n1 + n2 + n3);
    }
    if gids.is_none() {
        let mut sum: i128 = 0;
        let mut count: u64 = 0;
        for i in 0..len {
            let v = slice.get(i).copied().unwrap_or(NUMERIC8_NULL);
            let valid = mask.test(i) && v != NUMERIC8_NULL;
            sum += i128::from(v) & -i128::from(valid);
            count += u64::from(valid);
        }
        let st = num_sum_state_at(accs, di)?;
        return num_sum_add_total(st, sum, scale, count);
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if v != NUMERIC8_NULL => v,
            _ => continue,
        };
        let st = num_sum_state_at(accs, gid_at(gids, i) * stride + di)?;
        num_sum_push_coeff(st, i128::from(v), scale)?;
    }
    Ok(())
}

/// Typed fixed-tier numeric sum over a 16-byte coefficient slice.
/// Coefficients can approach `10^38`, so adds are checked per row
/// and promote the accumulator to exact `Decimal` on overflow
/// (the generic path's result, only slower on extreme sums).
pub(super) fn kern_sum_num16_slice(
    slice: &[i128],
    scale: i32,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let st = num_sum_state_at(accs, di)?;
        if mask.is_all() {
            let lim = len.min(slice.len());
            for &v in &slice[..lim] {
                if v != NUMERIC16_NULL {
                    num_sum_push_coeff(st, v, scale)?;
                }
            }
        } else {
            for i in 0..len {
                if !kept(mask, i) {
                    continue;
                }
                if let Some(&v) = slice.get(i) {
                    if v != NUMERIC16_NULL {
                        num_sum_push_coeff(st, v, scale)?;
                    }
                }
            }
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if v != NUMERIC16_NULL => v,
            _ => continue,
        };
        let st = num_sum_state_at(accs, gid_at(gids, i) * stride + di)?;
        num_sum_push_coeff(st, v, scale)?;
    }
    Ok(())
}

/// Fused one-pass float-slice aggregates for the ungrouped,
/// unfiltered case: several defs over the *same* plain float column
/// (the Q1 shape — `sum`/`avg`/`min`/`max`/`count(x)` over `px`) in
/// a single scan of the slice. The shape is matched once per group
/// (not per row), and the float sum uses the identical 4-lane
/// assignment as [`kern_sum_float_slice`]'s ungrouped branch, so
/// results are bit-identical to running the per-def kernels.
/// `members` are `(def index, def)` pairs sharing the slice.
pub(super) fn kern_fused_float_slice(
    slice: &[f64],
    members: &[(usize, &AggregateDef)],
    accs: &mut [Acc],
) -> Result<()> {
    let (mut s0, mut s1, mut s2, mut s3) = (
        CompensatedSum::default(),
        CompensatedSum::default(),
        CompensatedSum::default(),
        CompensatedSum::default(),
    );
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut best_min: Option<f64> = None;
    let mut best_max: Option<f64> = None;
    let (chunks, remainder) = slice.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        if !rel_float_is_null(a) {
            s0.push(a);
            n0 += 1;
            if best_min.is_none_or(|cur| cur.is_nan() || a < cur) {
                best_min = Some(a);
            }
            if best_max.is_none_or(|cur| a.is_nan() || a > cur) {
                best_max = Some(a);
            }
        }
        if !rel_float_is_null(b) {
            s1.push(b);
            n1 += 1;
            if best_min.is_none_or(|cur| cur.is_nan() || b < cur) {
                best_min = Some(b);
            }
            if best_max.is_none_or(|cur| b.is_nan() || b > cur) {
                best_max = Some(b);
            }
        }
        if !rel_float_is_null(c) {
            s2.push(c);
            n2 += 1;
            if best_min.is_none_or(|cur| cur.is_nan() || c < cur) {
                best_min = Some(c);
            }
            if best_max.is_none_or(|cur| c.is_nan() || c > cur) {
                best_max = Some(c);
            }
        }
        if !rel_float_is_null(d) {
            s3.push(d);
            n3 += 1;
            if best_min.is_none_or(|cur| cur.is_nan() || d < cur) {
                best_min = Some(d);
            }
            if best_max.is_none_or(|cur| d.is_nan() || d > cur) {
                best_max = Some(d);
            }
        }
    }
    for &v in remainder {
        if !rel_float_is_null(v) {
            s0.push(v);
            n0 += 1;
            if best_min.is_none_or(|cur| cur.is_nan() || v < cur) {
                best_min = Some(v);
            }
            if best_max.is_none_or(|cur| v.is_nan() || v > cur) {
                best_max = Some(v);
            }
        }
    }
    s0.merge(s1);
    s0.merge(s2);
    s0.merge(s3);
    let total = s0;
    let total_n = n0 + n1 + n2 + n3;
    for &(di, def) in members {
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(total);
                *n += total_n;
            }
            Acc::Count(n) => {
                debug_assert_eq!(def.func, AggFunc::Count);
                *n += total_n;
            }
            Acc::MinMaxF(best, is_max) => {
                let cand = if *is_max { best_max } else { best_min };
                if let Some(c) = cand {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(c);
                    }
                }
            }
            _ => return Err(internal_err("fused float accumulator mismatch")),
        }
    }
    Ok(())
}

/// Fused one-pass integer-slice aggregates for the ungrouped,
/// unfiltered case (see [`kern_fused_float_slice`]); the i128 sum
/// uses the identical 4-lane assignment and checked merge as
/// [`kern_sum_long_slice`]'s ungrouped branch. `LONG_NULL`
/// (`i64::MIN`) is the NULL sentinel for both Long and Timestamp
/// storage slices.
pub(super) fn kern_fused_long_slice(
    slice: &[i64],
    members: &[(usize, &AggregateDef)],
    accs: &mut [Acc],
) -> Result<()> {
    let (mut s0, mut s1, mut s2, mut s3) = (0i128, 0i128, 0i128, 0i128);
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let mut best_min: Option<i64> = None;
    let mut best_max: Option<i64> = None;
    let (chunks, remainder) = slice.as_chunks::<4>();
    macro_rules! take {
        ($v:expr, $s:ident, $n:ident) => {
            if $v != LONG_NULL {
                $s += i128::from($v);
                $n += 1;
                if best_min.is_none_or(|cur| $v < cur) {
                    best_min = Some($v);
                }
                if best_max.is_none_or(|cur| $v > cur) {
                    best_max = Some($v);
                }
            }
        };
    }
    for &[a, b, c, d] in chunks {
        take!(a, s0, n0);
        take!(b, s1, n1);
        take!(c, s2, n2);
        take!(d, s3, n3);
    }
    for &v in remainder {
        take!(v, s0, n0);
    }
    let total = (s0 + s1) + (s2 + s3);
    let total_n = n0 + n1 + n2 + n3;
    for &(di, def) in members {
        match acc_at(accs, di)? {
            Acc::SumLong(s, n) => {
                *s = s
                    .checked_add(total)
                    .ok_or_else(|| overflow_msg(def.func == AggFunc::Avg))?;
                *n += total_n;
            }
            Acc::AvgLong(s, n) => {
                *s = s
                    .checked_add(total)
                    .ok_or_else(|| overflow_msg(def.func == AggFunc::Avg))?;
                *n += total_n;
            }
            Acc::Count(n) => {
                debug_assert_eq!(def.func, AggFunc::Count);
                *n += total_n;
            }
            Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                let cand = if *is_max { best_max } else { best_min };
                if let Some(c) = cand {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(c);
                    }
                }
            }
            _ => return Err(internal_err("fused long accumulator mismatch")),
        }
    }
    Ok(())
}
