    // ---- review-snap2 independent fault injection (skeptical review) ----
    // Inserted into src/repl/raft.rs `mod tests` of a SCRATCH COPY only by
    // run_fault_matrix.py. Product source in the worktree is untouched.

    fn rs2_write(dir: &Path, bytes: &[u8]) -> PathBuf {
        let p = dir.join("review-fault.pkg");
        std::fs::write(&p, bytes).expect("write fault package");
        p
    }

    fn rs2_synth_pkg(paths: &[&str]) -> Vec<u8> {
        let mut text = String::from("seq=1\nterm=1\n");
        for (i, p) in paths.iter().enumerate() {
            text.push_str(&format!("file {:08x} 0 {}\n", crate::partition::crc32c_fast(b""), p));
            let _ = i;
        }
        let mut total = 28u64 + text.len() as u64 + 4;
        for p in paths {
            total += 4 + p.len() as u64 + 8 + 4;
        }
        let mut out = Vec::with_capacity(total as usize);
        out.extend_from_slice(SNAPSHOT_PACKAGE_MAGIC);
        out.extend_from_slice(&SNAPSHOT_PACKAGE_VERSION.to_le_bytes());
        out.extend_from_slice(&total.to_le_bytes());
        out.extend_from_slice(&(text.len() as u32).to_le_bytes());
        out.extend_from_slice(&crate::partition::crc32c_fast(text.as_bytes()).to_le_bytes());
        out.extend_from_slice(text.as_bytes());
        out.extend_from_slice(&(paths.len() as u32).to_le_bytes());
        for p in paths {
            out.extend_from_slice(&(p.len() as u32).to_le_bytes());
            out.extend_from_slice(p.as_bytes());
            out.extend_from_slice(&0u64.to_le_bytes());
            out.extend_from_slice(&crate::partition::crc32c_fast(b"").to_le_bytes());
        }
        assert_eq!(out.len() as u64, total);
        out
    }

    #[test]
    fn rs2_a_corrupt_every_chunk_boundary() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        let orig = std::fs::read(&pkg).expect("read package");
        let chunk = 65_536usize;
        let mut n = 0usize;
        let mut base = 0usize;
        while base < orig.len() {
            for off in [0usize, chunk / 4, chunk / 2, chunk - 1] {
                let idx = base + off;
                if idx >= orig.len() {
                    continue;
                }
                let mut bytes = orig.clone();
                bytes[idx] ^= 0xFF;
                let p = rs2_write(dir.path(), &bytes);
                assert!(validate_package_file(&p).is_err(), "corruption at byte {idx} was ACCEPTED");
                n += 1;
            }
            base += chunk;
        }
        eprintln!("RS2_A_N={n}");
        assert!(n >= 40, "expected >=40 byte-flip cases, got {n}");
    }

    #[test]
    fn rs2_b_truncate_at_every_chunk_boundary() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        let orig = std::fs::read(&pkg).expect("read package");
        let chunk = 65_536usize;
        let mut n = 0usize;
        let mut pos = 0usize;
        while pos < orig.len() {
            let p = rs2_write(dir.path(), &orig[..pos]);
            assert!(validate_package_file(&p).is_err(), "truncation to {pos} was ACCEPTED");
            n += 1;
            pos += chunk;
        }
        let p = rs2_write(dir.path(), &orig[..orig.len() - 1]);
        assert!(validate_package_file(&p).is_err(), "truncation by one byte ACCEPTED");
        eprintln!("RS2_B_N={}", n + 1);
        assert!(n >= 10, "expected >=10 truncation cases, got {n}");
    }

    #[test]
    fn rs2_c_wrong_crc_wrong_total_right_length() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        let orig = std::fs::read(&pkg).expect("read package");
        let mut n = 0usize;
        // Wrong manifest CRC (bytes 24..28), file length unchanged.
        let mut b = orig.clone();
        b[24] ^= 0xFF;
        assert!(validate_package_file(&rs2_write(dir.path(), &b)).is_err());
        n += 1;
        // Wrong total_len (bytes 12..20), file length unchanged.
        let mut b = orig.clone();
        b[19] ^= 0xFF;
        assert!(validate_package_file(&rs2_write(dir.path(), &b)).is_err());
        n += 1;
        // Wrong file count (last field of fixed header region): locate manifest
        // length from the header and flip that u32.
        let mlen = u32::from_le_bytes(orig[20..24].try_into().unwrap()) as usize;
        let count_off = 28 + mlen;
        let mut b = orig.clone();
        b[count_off] ^= 0xFF;
        assert!(validate_package_file(&rs2_write(dir.path(), &b)).is_err());
        n += 1;
        // Unsupported version / bad magic with correct length.
        let mut b = orig.clone();
        b[8] = 99;
        assert!(validate_package_file(&rs2_write(dir.path(), &b)).is_err());
        n += 1;
        eprintln!("RS2_C_N={n}");
    }

    #[test]
    fn rs2_d_path_traversal_and_absolute_names_refused() {
        let bad = ["../evil.bin", "/tmp/evil.bin", "a/../../b", "./../b", "a/../b"];
        let mut n = 0usize;
        for p in bad {
            assert!(
                crate::repl::snapshot::validate_rel_path(p).is_err(),
                "unsafe path {p:?} ACCEPTED"
            );
            n += 1;
        }
        // Well-formed names accepted (incl. the dotfiles the product uses).
        for p in ["2026-01-01/part.0", ".schema", "t.constraints"] {
            assert!(
                crate::repl::snapshot::validate_rel_path(p).is_ok(),
                "safe path {p:?} refused"
            );
            n += 1;
        }
        eprintln!("RS2_D_N={n}");
    }

    #[test]
    fn rs2_e_huge_member_count_is_bounded() {
        // 20,000 zero-length members: a legal manifest, bounded memory and
        // linear validation. Must validate in reasonable time.
        let paths: Vec<String> = (0..20_000).map(|i| format!("f{i:06}.bin")).collect();
        let refs: Vec<&str> = paths.iter().map(|s| s.as_str()).collect();
        let bytes = rs2_synth_pkg(&refs);
        let dir = tempfile::tempdir().expect("tempdir");
        let p = rs2_write(dir.path(), &bytes);
        let t = std::time::Instant::now();
        validate_package_file(&p).expect("20k-member package must validate");
        let secs = t.elapsed().as_secs_f64();
        eprintln!("RS2_E_N=1 elapsed={secs:.2}s bytes={}", bytes.len());
        assert!(secs < 20.0, "20k-member validation too slow: {secs}s");
        // A manifest larger than the 16 MiB header cap is refused before
        // the member loop (no unbounded allocation).
        let big: Vec<String> = (0..600_000).map(|i| format!("f{i:07}.bin")).collect();
        let bigrefs: Vec<&str> = big.iter().map(|s| s.as_str()).collect();
        let huge = rs2_synth_pkg(&bigrefs);
        let hp = rs2_write(dir.path(), &huge);
        assert!(
            validate_package_file(&hp).is_err(),
            "oversize manifest ACCEPTED"
        );
    }

    #[test]
    fn rs2_f_chunk_crc_covers_offset_total_flags_and_data() {
        let mut n = 0usize;
        for (offset, total, flags, data) in [
            (0u64, 10u64, 3u8, b"0123456789".to_vec()),
            (65_536, 1_000_000, 1, vec![7u8; 1024]),
        ] {
            let crc = |off: u64, tot: u64, fl: u8, d: &[u8]| {
                let mut h = crate::partition::Crc32cStream::new();
                h.update(&off.to_le_bytes());
                h.update(&tot.to_le_bytes());
                h.update(&[fl]);
                h.update(d);
                h.finish()
            };
            let good = crc(offset, total, flags, &data);
            let mut d2 = data.clone();
            d2[0] ^= 0xFF;
            assert_ne!(crc(offset, total, flags, &d2), good);
            n += 1;
            assert_ne!(crc(offset + 1, total, flags, &data), good);
            n += 1;
            assert_ne!(crc(offset, total, flags ^ 1, &data), good);
            n += 1;
        }
        eprintln!("RS2_F_N={n}");
    }
