use super::*;

#[test]
fn repo_name_from_url_extracts_name() {
    assert_eq!(
        repo_name_from_url("https://github.com/owner/repo.git").unwrap(),
        "repo"
    );
    assert_eq!(
        repo_name_from_url("https://github.com/owner/repo/").unwrap(),
        "repo"
    );
    assert_eq!(
        repo_name_from_url("https://github.com/owner/repo?tab=readme#top").unwrap(),
        "repo"
    );
    assert_eq!(
        repo_name_from_url("http://example.test/group/repo").unwrap(),
        "repo"
    );
}

#[test]
fn repo_name_from_url_rejects_bad_urls() {
    assert!(repo_name_from_url("git@github.com:owner/repo.git").is_err());
    assert!(repo_name_from_url("https://github.com/").is_err());
    assert!(repo_name_from_url("https://github.com/owner/").is_err());
    assert!(repo_name_from_url("https://github.com/owner/a*b").is_err());
}
