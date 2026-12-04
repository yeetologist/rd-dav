use regex::Regex;
use serde::Deserialize;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct CategoryRuleConfig {
    pub name: String,
    #[serde(default)]
    pub regex: Vec<String>,
    #[serde(default)]
    pub has_episodes: bool,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct AppConfig {
    #[serde(default)]
    pub alldebrid_key_file: Option<String>,
    #[serde(default)]
    pub categories: Vec<CategoryRuleConfig>,
}

pub struct CompiledCategory {
    pub name: String,
    pub regexes: Vec<Regex>,
    pub has_episodes: bool,
}

pub struct Categorizer {
    episode_re: Regex,
    rules: Vec<CompiledCategory>,
}

impl Categorizer {
    pub fn from_config(cfg: &AppConfig) -> Self {
        let episode_re = Regex::new(r"(?i)(?:^|[\s._\-\[\(])(?:S\d{1,2}E\d{1,3}|\d{1,2}x\d{2,3}|E\d{2,3}|Season[\s._-]?\d{1,2})(?:$|[\s._\-\]\)])")
            .unwrap();

        let source_rules = if cfg.categories.is_empty() {
            vec![
                CategoryRuleConfig {
                    name: "anime".into(),
                    regex: vec![
                        r"\[[0-9A-Fa-f]{8}\]".into(),
                        r"(?i)\b(?:SubsPlease|Erai-raws|HorribleSubs|Judas|EMBER|ASW)\b".into(),
                    ],
                    has_episodes: false,
                },
                CategoryRuleConfig {
                    name: "shows".into(),
                    regex: vec![],
                    has_episodes: true,
                },
                CategoryRuleConfig {
                    name: "movies".into(),
                    regex: vec![r".*".into()],
                    has_episodes: false,
                },
            ]
        } else {
            cfg.categories.clone()
        };

        let rules = source_rules
            .into_iter()
            .map(|r| CompiledCategory {
                name: r.name,
                regexes: r.regex.iter().filter_map(|p| Regex::new(p).ok()).collect(),
                has_episodes: r.has_episodes,
            })
            .collect();

        Self { episode_re, rules }
    }

    pub fn category_names(&self) -> Vec<&str> {
        self.rules.iter().map(|r| r.name.as_str()).collect()
    }

    pub fn classify(&self, folder_name: &str, file_names: &[String]) -> Option<&str> {
        for rule in &self.rules {
            if rule.has_episodes
                && (self.episode_re.is_match(folder_name)
                    || file_names.iter().any(|f| self.episode_re.is_match(f)))
            {
                return Some(rule.name.as_str());
            }
            for re in &rule.regexes {
                if re.is_match(folder_name) || file_names.iter().any(|f| re.is_match(f)) {
                    return Some(rule.name.as_str());
                }
            }
        }
        None
    }
}

pub fn load_app_config(path: Option<&Path>) -> AppConfig {
    let Some(p) = path else {
        return AppConfig::default();
    };
    if !p.exists() {
        return AppConfig::default();
    }
    fs::read_to_string(p)
        .ok()
        .and_then(|s| toml::from_str::<AppConfig>(&s).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn categorizes_anime_shows_and_movies() {
        let cat = Categorizer::from_config(&AppConfig::default());
        assert_eq!(
            cat.classify("[SubsPlease] Black Clover - 173 (1080p) [2FEF7527]", &[]),
            Some("anime")
        );
        assert_eq!(
            cat.classify(
                "The.Terminal.List",
                &["The.Terminal.List.S01E01.mkv".into()]
            ),
            Some("shows")
        );
        assert_eq!(
            cat.classify("Dune.Part.Two.2024.2160p", &["Dune.mkv".into()]),
            Some("movies")
        );
    }
}
