import pytest
from git import Actor, Repo

from biothings.utils import version


@pytest.fixture
def version_repositories(tmp_path):
    author = Actor("Version test", "version-test@example.invalid")
    upstream_path = tmp_path / "upstream"
    checkout_path = tmp_path / "checkout"

    with Repo.init(upstream_path, initial_branch="main") as upstream:
        first = upstream.index.commit("Initial commit", author=author, committer=author).hexsha
        with Repo.clone_from(upstream_path, checkout_path):
            yield upstream, checkout_path, first, author


@pytest.fixture
def opened_repositories(monkeypatch):
    repositories = []

    def open_repo(*args, **kwargs):
        repo = Repo(*args, **kwargs)
        repositories.append(repo)
        return repo

    monkeypatch.setattr(version, "Repo", open_repo)
    yield repositories
    for repo in repositories:
        repo.close()


def assert_git_processes_released(repositories):
    assert len(repositories) == 1
    git = repositories[0].git
    assert git.cat_file_header is None
    assert git.cat_file_all is None


def test_version_check_closes_repo_when_up_to_date(version_repositories, opened_repositories):
    _, checkout, _, _ = version_repositories

    assert version.check_new_version(checkout) is None
    assert_git_processes_released(opened_repositories)


def test_version_check_closes_repo_after_reading_new_commits(version_repositories, opened_repositories):
    upstream, checkout, _, author = version_repositories
    latest = upstream.index.commit("New release", author=author, committer=author).hexsha

    changes = version.check_new_version(checkout)

    assert changes["latest"] == latest[:6]
    assert changes["total"] == 1
    assert changes["commits"][0]["message"] == "New release"
    assert_git_processes_released(opened_repositories)


def test_get_version_closes_repo_after_reading_commit(version_repositories, opened_repositories):
    _, checkout, first, _ = version_repositories

    info = version.get_version(checkout)

    assert info["commit"] == first[:6]
    assert info["branch"] == "main"
    assert_git_processes_released(opened_repositories)
