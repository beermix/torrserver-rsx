use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tors_disc::bdmv::{parse_bdmt_xml, parse_mpls};
use tors_disc::dvd::parse_vts_media_info;
use tors_disc::naming::{
    clean_disc_title, disambiguate_names, format_virtual_filename, resolve_title_and_lang,
    LabelLang, PlaylistRole,
};
use tors_disc::{
    deserialize_disc_plan, resolve_torrent, serialize_disc_plan, DiscError, RawFile,
    TorrentFileSource, CURRENT_SCHEMA_VERSION, ID_BASE_BDMV, ID_BASE_DVD,
};

struct MemTorrent {
    files: Vec<RawFile>,
    data: HashMap<String, Vec<u8>>,
}

impl MemTorrent {
    fn with_virtual_sizes(entries: Vec<(String, Vec<u8>, i64)>) -> Arc<Self> {
        let mut files = Vec::with_capacity(entries.len());
        let mut data = HashMap::with_capacity(entries.len());
        for (i, (p, bytes, vlen)) in entries.into_iter().enumerate() {
            files.push(RawFile::with_id((i + 1) as i32, &p, vlen));
            data.insert(p, bytes);
        }
        Arc::new(Self { files, data })
    }
}

#[async_trait]
impl TorrentFileSource for MemTorrent {
    fn files(&self) -> Vec<RawFile> {
        self.files.clone()
    }

    fn is_piece_complete(&self, _file_path: &str, _offset: u64, _len: u64) -> bool {
        true
    }

    fn read_complete_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError> {
        let buf = self
            .data
            .get(file_path)
            .ok_or_else(|| DiscError::NotFound(file_path.to_string()))?;
        let start = offset as usize;
        let end = start.saturating_add(len).min(buf.len());
        if start >= buf.len() {
            return Ok(Vec::new());
        }
        Ok(buf[start..end].to_vec())
    }

    async fn read_range(
        &self,
        file_path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, DiscError> {
        self.read_complete_range(file_path, offset, len)
    }
}

struct FullStnSpec<'a> {
    clip: &'a str,
    in_45k: u32,
    out_45k: u32,
    video_coding: u8,
    video_format_nibble: u8,
    audio_langs: &'a [&'a str],
}

fn build_full_stn_table(video_coding: u8, video_format_nibble: u8, audio_langs: &[&str]) -> Vec<u8> {
    let mut body = Vec::new();
    // Video stream entry (type 1 + PID 0x1011 + pad)
    let v_entry = [0x01u8, 0x10, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    body.push(v_entry.len() as u8);
    body.extend_from_slice(&v_entry);
    // Video stream attributes
    let v_attr = [video_coding, (video_format_nibble << 4) | 0x01, 0x00, 0x00, 0x00];
    body.push(v_attr.len() as u8);
    body.extend_from_slice(&v_attr);

    // Audio stream entries
    for (i, lang) in audio_langs.iter().enumerate() {
        let a_entry = [0x01u8, 0x11, i as u8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
        body.push(a_entry.len() as u8);
        body.extend_from_slice(&a_entry);
        let mut a_attr = vec![0x86u8, 0x61];
        a_attr.extend_from_slice(lang.as_bytes());
        body.push(a_attr.len() as u8);
        body.extend_from_slice(&a_attr);
    }

    // 2B reserved + 8 count bytes + 4B reserved = 14B header inside stn_len
    let mut stn = Vec::new();
    let stn_len = (14 + body.len()) as u16;
    stn.extend_from_slice(&stn_len.to_be_bytes());
    stn.extend_from_slice(&[0u8; 2]); // reserved
    stn.push(1); // num_prim_video
    stn.push(audio_langs.len() as u8); // num_prim_audio
    stn.push(0); // num_pg
    stn.push(0); // num_ig
    stn.push(0); // num_sec_audio
    stn.push(0); // num_sec_video
    stn.push(0); // num_pip_pg
    stn.push(0); // num_dv
    stn.extend_from_slice(&[0u8; 4]); // reserved
    stn.extend_from_slice(&body);
    stn
}

fn build_mpls_full(items: &[FullStnSpec<'_>]) -> Vec<u8> {
    let mut pl_body = Vec::new();
    pl_body.extend_from_slice(&0u16.to_be_bytes()); // reserved
    pl_body.extend_from_slice(&(items.len() as u16).to_be_bytes());
    pl_body.extend_from_slice(&0u16.to_be_bytes()); // sub_path count

    for item in items {
        let mut ib = Vec::new();
        ib.extend_from_slice(item.clip.as_bytes());
        ib.extend_from_slice(b"M2TS");
        ib.extend_from_slice(&5u16.to_be_bytes()); // conn_condition = 5 (seamless)
        ib.push(0); // ref_stc
        ib.extend_from_slice(&item.in_45k.to_be_bytes());
        ib.extend_from_slice(&item.out_45k.to_be_bytes());
        ib.extend_from_slice(&[0u8; 8]); // UO mask
        ib.push(0); // random_access
        ib.push(0); // still_mode
        ib.extend_from_slice(&0u16.to_be_bytes()); // still_time
        let stn = build_full_stn_table(item.video_coding, item.video_format_nibble, item.audio_langs);
        ib.extend_from_slice(&stn);

        pl_body.extend_from_slice(&(ib.len() as u16).to_be_bytes());
        pl_body.extend_from_slice(&ib);
    }

    let mut out = Vec::new();
    out.extend_from_slice(b"MPLS0300");
    out.extend_from_slice(&40u32.to_be_bytes()); // PlayList_start_address
    out.extend_from_slice(&0u32.to_be_bytes()); // PlayListMark_start_address
    out.resize(40, 0);
    out.extend_from_slice(&(pl_body.len() as u32).to_be_bytes());
    out.extend_from_slice(&pl_body);
    out
}

fn build_dvd_vts_ifo_with_media(
    pgc_specs: &[(f64, Vec<(u32, u32)>)],
    vid_attr: u16,
    langs: &[&str],
) -> Vec<u8> {
    let sec = 2048usize;
    let mut data = vec![0u8; sec * 2];
    data[0..12].copy_from_slice(b"DVDVIDEO-VTS");
    data[0xCC..0xD0].copy_from_slice(&1u32.to_be_bytes()); // VTS_PGCIT at sector 1

    // Video & audio attributes at 0x200
    data[0x200..0x202].copy_from_slice(&vid_attr.to_be_bytes());
    data[0x202..0x204].copy_from_slice(&(langs.len() as u16).to_be_bytes());
    for (i, lang) in langs.iter().enumerate() {
        let off = 0x204 + i * 8;
        data[off] = 0x04; // language type present
        let b = lang.as_bytes();
        data[off + 2] = b[0];
        data[off + 3] = b[1];
    }

    let pgcit_off = sec;
    let nr = pgc_specs.len();
    data[pgcit_off..pgcit_off + 2].copy_from_slice(&(nr as u16).to_be_bytes());

    let mut cur = 8 + nr * 8;
    for (i, (dur_sec, cells)) in pgc_specs.iter().enumerate() {
        let srp_off = pgcit_off + 8 + i * 8;
        data[srp_off + 4..srp_off + 8].copy_from_slice(&(cur as u32).to_be_bytes());

        let pgc_off = pgcit_off + cur;
        data[pgc_off + 3] = cells.len() as u8;
        let total_s = *dur_sec as u32;
        let hh = total_s / 3600;
        let mm = (total_s % 3600) / 60;
        let ss = total_s % 60;
        let bcd = |v: u32| (((v / 10) << 4) | (v % 10)) as u8;
        data[pgc_off + 4] = bcd(hh);
        data[pgc_off + 5] = bcd(mm);
        data[pgc_off + 6] = bcd(ss);
        data[pgc_off + 7] = 0x40; // 25fps

        let cpbit_rel = 0xEAusize;
        data[pgc_off + 0xE8..pgc_off + 0xEA].copy_from_slice(&(cpbit_rel as u16).to_be_bytes());
        let cpbit_off = pgc_off + cpbit_rel;
        for (ci, &(first_s, last_s)) in cells.iter().enumerate() {
            let cb = cpbit_off + ci * 24;
            data[cb + 8..cb + 12].copy_from_slice(&first_s.to_be_bytes());
            data[cb + 20..cb + 24].copy_from_slice(&last_s.to_be_bytes());
        }
        cur += cpbit_rel + cells.len() * 24;
    }

    let last_byte = (cur - 1) as u32;
    data[pgcit_off + 4..pgcit_off + 8].copy_from_slice(&last_byte.to_be_bytes());
    data
}

#[test]
fn stn_table_full_hevc_avc_and_audio_langs() {
    let mpls = build_mpls_full(&[FullStnSpec {
        clip: "00503",
        in_45k: 45_000,
        out_45k: 45_000 * 9061,
        video_coding: 0x24,        // HEVC
        video_format_nibble: 8,    // 2160p
        audio_langs: &["eng", "RUS", "und", "eng", "jpn"],
    }]);
    let pl = parse_mpls(&mpls).unwrap();
    let vi = pl.video_info.as_ref().unwrap();
    assert_eq!(vi.codec, "HEVC");
    assert_eq!(vi.resolution, "2160p");
    assert_eq!(vi.height, 2160);
    assert_eq!(vi.format_spec().as_deref(), Some("2160p HEVC"));
    assert_eq!(pl.audio_langs, vec!["eng", "rus", "jpn"]);

    let mpls_avc = build_mpls_full(&[FullStnSpec {
        clip: "00010",
        in_45k: 45_000,
        out_45k: 45_000 * 1801,
        video_coding: 0x1B,     // AVC
        video_format_nibble: 6, // 1080p
        audio_langs: &["deu"],
    }]);
    let pl_avc = parse_mpls(&mpls_avc).unwrap();
    assert_eq!(
        pl_avc.video_info.as_ref().unwrap().format_spec().as_deref(),
        Some("1080p AVC")
    );
    assert_eq!(pl_avc.audio_langs, vec!["deu"]);
}

#[test]
fn stn_table_short_5byte_backwards_compatible() {
    let mut ib = Vec::new();
    ib.extend_from_slice(b"00001M2TS");
    ib.extend_from_slice(&1u16.to_be_bytes());
    ib.push(0);
    ib.extend_from_slice(&45_000u32.to_be_bytes());
    ib.extend_from_slice(&(45_000u32 * 600).to_be_bytes());
    ib.extend_from_slice(&[0u8; 12]);
    // Minimal 5-byte STN_table (no stream entries)
    ib.extend_from_slice(&5u16.to_be_bytes());
    ib.extend_from_slice(&[0, 0, 1, 2, 1]);

    let mut pl_body = Vec::new();
    pl_body.extend_from_slice(&[0, 0, 0, 1, 0, 0]);
    pl_body.extend_from_slice(&(ib.len() as u16).to_be_bytes());
    pl_body.extend_from_slice(&ib);

    let mut mpls = Vec::new();
    mpls.extend_from_slice(b"MPLS0200");
    mpls.extend_from_slice(&40u32.to_be_bytes());
    mpls.extend_from_slice(&0u32.to_be_bytes());
    mpls.resize(40, 0);
    mpls.extend_from_slice(&(pl_body.len() as u32).to_be_bytes());
    mpls.extend_from_slice(&pl_body);

    let pl = parse_mpls(&mpls).unwrap();
    assert_eq!(pl.audio_count, 2);
    assert_eq!(pl.pg_count, 1);
    assert!(pl.video_info.is_none());
    assert!(pl.audio_langs.is_empty());
}

#[test]
fn bdmt_xml_parsing_and_normalization() {
    let xml = r#"<?xml version="1.0" encoding="utf-8"?>
<disclib xmlns="urn:BDA:bdmv;disclib">
  <di:discinfo xmlns:di="urn:BDA:bdmv;discinfo">
    <di:title>
      <di:name>BLACK HAWK DOWN - BLU-RAY™</di:name>
    </di:title>
  </di:discinfo>
</disclib>"#;
    assert_eq!(parse_bdmt_xml(xml.as_bytes()).as_deref(), Some("Black Hawk Down"));

    let entities = r#"<di:discinfo xmlns:di="urn:BDA:bdmv;discinfo"><di:title><di:name>Law &amp; Order: &#x27;SVU&#x27;</di:name></di:title></di:discinfo>"#;
    assert_eq!(
        parse_bdmt_xml(entities.as_bytes()).as_deref(),
        Some("Law & Order: 'SVU'")
    );

    // UTF-16LE with BOM
    let utf16_str = "<di:discinfo><di:title><di:name>ЧЁРНЫЙ ЯСТРЕБ</di:name></di:title></di:discinfo>";
    let mut utf16_bytes = vec![0xFFu8, 0xFEu8];
    for u in utf16_str.encode_utf16() {
        utf16_bytes.extend_from_slice(&u.to_le_bytes());
    }
    assert_eq!(
        parse_bdmt_xml(&utf16_bytes).as_deref(),
        Some("Чёрный Ястреб")
    );

    // Placeholders rejected
    let placeholder = "<discinfo><title><name>BDMV</name></title></discinfo>";
    assert_eq!(parse_bdmt_xml(placeholder.as_bytes()), None);

    // Real-world BDMV metadata edge cases found on 17 real optical discs:
    let bhd_uhd = "<di:discinfo><di:title><di:name>Black Hawk Down \u{2013} 4K Ultra HD</di:name></di:title></di:discinfo>";
    assert_eq!(parse_bdmt_xml(bhd_uhd.as_bytes()).as_deref(), Some("Black Hawk Down"));

    let backtick = "<di:discinfo><di:title><di:name>Why don`t you just die!</di:name></di:title></di:discinfo>";
    assert_eq!(parse_bdmt_xml(backtick.as_bytes()).as_deref(), Some("Why don't you just die!"));

    let semicolon = "<di:discinfo><di:title><di:name>STEINS;GATE MOVIE</di:name></di:title></di:discinfo>";
    assert_eq!(parse_bdmt_xml(semicolon.as_bytes()).as_deref(), Some("Steins;Gate Movie"));

    let cjk = "<di:discinfo><di:title><di:name>星のカービィ HDリマスター版 まるごとコンプリートBOX DISC01</di:name></di:title></di:discinfo>";
    assert_eq!(
        parse_bdmt_xml(cjk.as_bytes()).as_deref(),
        Some("星のカービィ HDリマスター版 まるごとコンプリートBOX DISC01")
    );

    let vol_code = "<di:discinfo><di:title><di:name>AC_S1_P1_D1</di:name></di:title></di:discinfo>";
    assert_eq!(parse_bdmt_xml(vol_code.as_bytes()), None);
}

#[test]
fn clean_disc_title_edge_cases() {
    assert_eq!(
        clean_disc_title("Black.Hawk.Down.2001.COMPLETE.UHD.BLURAY").as_deref(),
        Some("Black Hawk Down (2001)")
    );
    assert_eq!(
        clean_disc_title("Blade.Runner.2049.2017.COMPLETE.UHD.BLURAY").as_deref(),
        Some("Blade Runner 2049 (2017)")
    );
    assert_eq!(
        clean_disc_title("2001.A.Space.Odyssey.1968.UHD.BluRay").as_deref(),
        Some("2001 A Space Odyssey (1968)")
    );
    assert_eq!(
        clean_disc_title("1917.2019.COMPLETE.BLURAY").as_deref(),
        Some("1917 (2019)")
    );
    assert_eq!(
        clean_disc_title("Chernobyl.2019.S01.COMPLETE.BLURAY/Disc 1").as_deref(),
        Some("Chernobyl (2019) S01")
    );
    assert_eq!(
        clean_disc_title("Interstellar.2014.UHD.BluRay.2160p.iso").as_deref(),
        Some("Interstellar (2014)")
    );
    assert_eq!(clean_disc_title("Disc 1"), None);
    assert_eq!(
        clean_disc_title("Папа.сдохни.2018.Blu-ray.1080p").as_deref(),
        Some("Папа сдохни (2018)")
    );
    assert_eq!(clean_disc_title("SEVENTH_SEAL").as_deref(), Some("Seventh Seal"));
    assert_eq!(
        clean_disc_title("WALLACE_AND_GROMIT").as_deref(),
        Some("Wallace and Gromit")
    );
    assert_eq!(
        clean_disc_title("Steins Gate Movie/BDROM").as_deref(),
        Some("Steins Gate Movie")
    );
}

#[test]
fn language_selection_and_collision_disambiguation() {
    // Multi-lang disc with rus meta -> Russian title and Russian labels
    let mut titles = HashMap::new();
    titles.insert("eng".to_string(), "Black Hawk Down".to_string());
    titles.insert("rus".to_string(), "Чёрный ястреб".to_string());
    let (t, lang) = resolve_title_and_lang(
        &titles,
        &["eng".into(), "rus".into()],
        &["eng".into(), "rus".into()],
        "Black.Hawk.Down.2001.COMPLETE.UHD.BLURAY",
    );
    assert_eq!(t.as_deref(), Some("Чёрный ястреб"));
    assert_eq!(lang, LabelLang::Ru);

    // Single original Japanese title without Russian -> keep original title, English UI labels
    let mut jpn_titles = HashMap::new();
    jpn_titles.insert("jpn".to_string(), "千と千尋の神隠し".to_string());
    let (t2, lang2) = resolve_title_and_lang(
        &jpn_titles,
        &["jpn".into()],
        &["jpn".into()],
        "Spirited.Away.2001.BluRay",
    );
    assert_eq!(t2.as_deref(), Some("千と千尋の神隠し"));
    assert_eq!(lang2, LabelLang::En);

    // Collision disambiguation appends #1 / #2 only on duplicates
    let mut names = vec![
        format_virtual_filename(Some("Film"), PlaylistRole::Bonus, 98, Some("1080p AVC"), 1200.0, LabelLang::En, ".ts"),
        format_virtual_filename(Some("Film"), PlaylistRole::Bonus, 99, Some("1080p AVC"), 1200.0, LabelLang::En, ".ts"),
        format_virtual_filename(Some("Film"), PlaylistRole::MainFeature, 800, Some("2160p HEVC"), 7200.0, LabelLang::En, ".ts"),
    ];
    disambiguate_names(&mut names, &[false, false, false]);
    assert_eq!(names[0], "Film - Bonus (1080p AVC, 20m) #1.ts");
    assert_eq!(names[1], "Film - Bonus (1080p AVC, 20m) #2.ts");
    assert_eq!(names[2], "Film (2160p HEVC, 2h 00m).ts");
}

#[tokio::test]
async fn bdmv_seamless_branching_with_bonus_and_russian_meta() {
    let dir = "Black.Hawk.Down.2001.COMPLETE.UHD.BLURAY";
    let t_ext_a = 45_000 * 8000;
    let t_ext_b = 45_000 * 1060;
    let t_bonus = 45_000 * 7380;

    // 00503 = Extended Cut (2h 31m, ~67 Mbps)
    let mpls_503 = build_mpls_full(&[
        FullStnSpec {
            clip: "00001",
            in_45k: 45_000,
            out_45k: 45_000 + t_ext_a,
            video_coding: 0x24,
            video_format_nibble: 8,
            audio_langs: &["eng", "rus"],
        },
        FullStnSpec {
            clip: "00002",
            in_45k: 45_000,
            out_45k: 45_000 + t_ext_b,
            video_coding: 0x24,
            video_format_nibble: 8,
            audio_langs: &["eng", "rus"],
        },
    ]);
    // 00501 = Theatrical Cut (2h 13m, shares 00001)
    let mpls_501 = build_mpls_full(&[FullStnSpec {
        clip: "00001",
        in_45k: 45_000,
        out_45k: 45_000 + t_ext_a,
        video_coding: 0x24,
        video_format_nibble: 8,
        audio_langs: &["eng", "rus"],
    }]);
    // 00099 = Low-bitrate Bonus (2h 03m, ~2 Mbps, 1080p AVC)
    let mpls_099 = build_mpls_full(&[FullStnSpec {
        clip: "00003",
        in_45k: 45_000,
        out_45k: 45_000 + t_bonus,
        video_coding: 0x1B,
        video_format_nibble: 6,
        audio_langs: &["eng"],
    }]);

    let bdmt_eng = r#"<di:discinfo xmlns:di="urn:BDA:bdmv;discinfo"><di:title><di:name>BLACK HAWK DOWN</di:name></di:title></di:discinfo>"#;

    let dummy = vec![0u8; 192 * 10];
    let tor = MemTorrent::with_virtual_sizes(vec![
        (format!("{dir}/BDMV/PLAYLIST/00503.mpls"), mpls_503, 4096),
        (format!("{dir}/BDMV/PLAYLIST/00501.mpls"), mpls_501, 4096),
        (format!("{dir}/BDMV/PLAYLIST/00099.mpls"), mpls_099, 4096),
        (format!("{dir}/BDMV/META/DL/bdmt_eng.xml"), bdmt_eng.as_bytes().to_vec(), bdmt_eng.len() as i64),
        // Sizes emulate ~67 Mbps for main clips and ~2 Mbps for bonus clip (exact 192B multiples).
        (format!("{dir}/BDMV/STREAM/00001.m2ts"), dummy.clone(), (68_000_000_000 / 192) * 192),
        (format!("{dir}/BDMV/STREAM/00002.m2ts"), dummy.clone(), (10_000_000_000 / 192) * 192),
        (format!("{dir}/BDMV/STREAM/00003.m2ts"), dummy, (1_850_000_000 / 192) * 192),
    ]);

    let plan = resolve_torrent("bhd", tor).await.unwrap().unwrap();
    assert_eq!(plan.entries.len(), 3);

    // IDs preserved identically for viewed history compatibility!
    assert_eq!(plan.entries[0].id, ID_BASE_BDMV + 503);
    assert_eq!(plan.entries[1].id, ID_BASE_BDMV + 501);
    assert_eq!(plan.entries[2].id, ID_BASE_BDMV + 99);

    // Numeric playlist IDs completely hidden from visible paths!
    for e in &plan.entries {
        assert!(!e.path.contains("00503"), "path leaked 00503: {}", e.path);
        assert!(!e.path.contains("00501"), "path leaked 00501: {}", e.path);
        assert!(!e.path.contains("00099"), "path leaked 00099: {}", e.path);
    }

    assert_eq!(
        plan.entries[0].path,
        format!("{dir}/Black Hawk Down - Расширенная версия (2160p HEVC, 2h 31m).ts")
    );
    assert_eq!(
        plan.entries[1].path,
        format!("{dir}/Black Hawk Down - Театральная версия (2160p HEVC, 2h 13m).m2ts")
    );
    assert_eq!(
        plan.entries[2].path,
        format!("{dir}/Black Hawk Down - Бонус (1080p AVC, 2h 03m).m2ts")
    );
}

#[tokio::test]
async fn bdmv_series_with_shared_logo_and_english_labels() {
    let dir = "Breaking.Bad.S01.BLURAY";
    let logo_ticks = 45_000 * 10; // shared 10s intro logo
    let ep_ticks = 45_000 * 2700; // 45m episode

    let make_ep = |clip: &'static str| {
        build_mpls_full(&[
            FullStnSpec {
                clip: "00090",
                in_45k: 45_000,
                out_45k: 45_000 + logo_ticks,
                video_coding: 0x1B,
                video_format_nibble: 6,
                audio_langs: &["eng"],
            },
            FullStnSpec {
                clip,
                in_45k: 45_000,
                out_45k: 45_000 + ep_ticks,
                video_coding: 0x1B,
                video_format_nibble: 6,
                audio_langs: &["eng"],
            },
        ])
    };

    let dummy = vec![0u8; 192 * 10];
    let tor = MemTorrent::with_virtual_sizes(vec![
        (format!("{dir}/BDMV/PLAYLIST/00001.mpls"), make_ep("00001"), 4096),
        (format!("{dir}/BDMV/PLAYLIST/00002.mpls"), make_ep("00002"), 4096),
        (format!("{dir}/BDMV/STREAM/00090.m2ts"), dummy.clone(), 50_000_000),
        (format!("{dir}/BDMV/STREAM/00001.m2ts"), dummy.clone(), 10_000_000_000),
        (format!("{dir}/BDMV/STREAM/00002.m2ts"), dummy, 10_000_000_000),
    ]);

    let plan = resolve_torrent("bb", tor).await.unwrap().unwrap();
    assert_eq!(plan.entries.len(), 2);
    assert_eq!(plan.entries[0].id, ID_BASE_BDMV + 1);
    assert_eq!(plan.entries[1].id, ID_BASE_BDMV + 2);
    assert_eq!(
        plan.entries[0].path,
        format!("{dir}/Breaking Bad S01 - Episode 01 (1080p AVC, 45m).ts")
    );
    assert_eq!(
        plan.entries[1].path,
        format!("{dir}/Breaking Bad S01 - Episode 02 (1080p AVC, 45m).ts")
    );
}

#[tokio::test]
async fn dvd_series_and_ifo_media_info() {
    let dir = "Twin.Peaks.1990.DVD9";
    // PAL (tv_std=1), MPEG-2 (coding=1), 720x576 (res=0)
    let vid_attr = (1u16 << 14) | (1u16 << 12);
    let ifo = build_dvd_vts_ifo_with_media(
        &[
            (2700.0, vec![(0, 100)]),
            (2700.0, vec![(101, 200)]),
        ],
        vid_attr,
        &["en", "ru"],
    );
    let mi = parse_vts_media_info(&ifo);
    assert_eq!(mi.video_spec.as_deref(), Some("576i MPEG-2"));
    assert_eq!(mi.audio_langs, vec!["eng", "rus"]);

    let vob = vec![0u8; 2048 * 250];
    let tor = MemTorrent::with_virtual_sizes(vec![
        (format!("{dir}/VIDEO_TS/VTS_01_0.IFO"), ifo.clone(), ifo.len() as i64),
        (format!("{dir}/VIDEO_TS/VTS_01_1.VOB"), vob.clone(), vob.len() as i64),
    ]);

    let plan = resolve_torrent("tp", tor).await.unwrap().unwrap();
    assert_eq!(plan.entries.len(), 2);
    assert_eq!(plan.entries[0].id, ID_BASE_DVD + 101);
    assert_eq!(plan.entries[1].id, ID_BASE_DVD + 102);
    assert_eq!(
        plan.entries[0].path,
        format!("{dir}/Twin Peaks (1990) - Серия 01 (576i MPEG-2, 45m).vob")
    );
    assert_eq!(
        plan.entries[1].path,
        format!("{dir}/Twin Peaks (1990) - Серия 02 (576i MPEG-2, 45m).vob")
    );
}

#[test]
fn schema_version_rejects_v1_cache() {
    assert_eq!(CURRENT_SCHEMA_VERSION, 2);
    let sample = tors_disc::DiscPlan {
        version: 1,
        info_hash: "h".into(),
        kind: tors_disc::DiscKind::Bdmv,
        screen_pass: false,
        hidden_prefixes: vec![],
        entries: vec![tors_disc::VirtualEntry {
            id: ID_BASE_BDMV + 503,
            path: "[BDMV] 00503 (2h 31m).ts".into(),
            length: 100,
            duration_ms: 9_060_000,
            duration_sec: 9060.0,
            mode: tors_disc::StreamMode::TsRebase,
            source_ref: "00503.mpls".into(),
            title_hint: None,
            screen_pass: false,
            segs: vec![],
        }],
        raw_hidden_count: 0,
    };
    let bytes = serialize_disc_plan(&sample).unwrap();
    assert!(deserialize_disc_plan(&bytes).unwrap().is_none());
}
