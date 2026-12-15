use super::*;
const RULE: &str = "mcp__mailhub";
const KEY: &str = "default_tools_approval_mode";
fn claude(raw: &str, remove: bool) -> Result<Option<String>> {
    let mut v = if raw.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str::<V>(raw)
            .map_err(|e| anyhow::anyhow!("is not plain JSON ({e}), so it was left as it is"))?
    };
    ensure!(
        v.is_object()
            && v.get("permissions").is_none_or(V::is_object)
            && v["permissions"].get("allow").is_none_or(V::is_array),
        "has no permissions.allow list where one belongs, so it was left as it is"
    );
    let mut rules = list(&v["permissions"], "allow").to_vec();
    if rules.iter().any(|x| x == RULE) != remove {
        return Ok(None);
    }
    if remove {
        rules.retain(|x| x != RULE)
    } else {
        rules.push(json!(RULE))
    }
    if rules.is_empty() {
        v["permissions"].as_object_mut().unwrap().remove("allow");
        if v["permissions"] == json!({}) {
            v.as_object_mut().unwrap().remove("permissions");
        }
    } else {
        v["permissions"]["allow"] = json!(rules)
    }
    Ok(Some(serde_json::to_string_pretty(&v)? + "\n"))
}
fn codex(raw: &str, remove: bool) -> Result<Option<String>> {
    let mut doc = raw.parse::<toml_edit::DocumentMut>().map_err(|_| {
        anyhow::anyhow!("would not read back as TOML after the change, so it was left as it is")
    })?;
    let Some(table) = doc
        .get_mut("mcp_servers")
        .and_then(|v| v.get_mut("mailhub"))
        .and_then(|v| v.as_table_mut())
    else {
        if remove {
            return Ok(None);
        }
        bail!("has no [mcp_servers.mailhub] table to pre-approve: register the server first")
    };
    if remove {
        if table.remove(KEY).is_none() {
            return Ok(None);
        }
    } else {
        if table.get(KEY).and_then(|v| v.as_str()) == Some("approve") {
            return Ok(None);
        }
        table.insert(KEY, toml_edit::value("approve"));
    }
    let mut out = doc.to_string();
    if raw.contains("\r\n") {
        out = out.replace("\r\n", "\n").replace('\n', "\r\n")
    }
    Ok(Some(out))
}
pub fn preapprove(args: &[String]) -> Result<u8> {
    if !(2..=3).contains(&args.len()) || args.len() == 3 && args[2] != "--remove" {
        return Ok(cli::usage("preapprove claude|codex [--remove]"));
    }
    let client = &args[1];
    let remove = args.len() == 3;
    let (key, folder, file) = match client.as_str() {
        "claude" => ("CLAUDE_CONFIG_DIR", ".claude", "settings.json"),
        "codex" => ("CODEX_HOME", ".codex", "config.toml"),
        _ => bail!("unknown client '{client}': claude or codex"),
    };
    let dir = env::var_os(key)
        .filter(|x| !x.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| store::home().join(folder));
    let path = dir.join(file);
    let mut out = json!({"client":client,"file":path});
    if client == "claude" {
        out["rule"] = json!(RULE)
    } else {
        out["setting"] = json!("[mcp_servers.mailhub] default_tools_approval_mode = \"approve\"")
    }
    let change = || -> Result<bool> {
        let text = match fs::read_to_string(&path) {
            Ok(v) => v,
            Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
            Err(e) => bail!("could not be read ({e})"),
        };
        let raw = text.trim_start_matches('\u{feff}');
        let Some(content) = (if client == "claude" {
            claude(raw, remove)
        } else {
            codex(raw, remove)
        })?
        else {
            return Ok(false);
        };
        fs::create_dir_all(&dir)?;
        let mut tmp = tempfile::NamedTempFile::new_in(&dir)?;
        if raw != text && client == "codex" {
            tmp.write_all(&[239, 187, 191])?
        }
        tmp.write_all(content.as_bytes())?;
        if let Ok(meta) = path.metadata() {
            tmp.as_file().set_permissions(meta.permissions())?
        }
        tmp.persist(&path)?;
        Ok(true)
    };
    match change() {
        Ok(v) => out["changed"] = json!(v),
        Err(e) => out["error"] = json!(format!("{} {e}", path.display())),
    }
    Ok(cli::output(out))
}
#[test]
fn scoped_edits() -> Result<()> {
    let raw = "[mcp_servers.other]\ncommand='x'\n[mcp_servers.mailhub]\ncommand='y'\n";
    let add = codex(raw, false)?.unwrap();
    assert!(codex(&add, false)?.is_none());
    assert_eq!(codex(&add, true)?.unwrap(), raw);
    assert!(codex("", false).is_err());
    assert!(claude("[]", false).is_err());
    assert_eq!(
        claude(&claude("{}", false)?.unwrap(), true)?.unwrap(),
        "{}\n"
    );
    Ok(())
}
