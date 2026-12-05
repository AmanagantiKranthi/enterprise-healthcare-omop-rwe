"""Golden test evaluation (omop_lakehouse.quality.golden_cms): differences fail unless explained."""

from __future__ import annotations

from omop_lakehouse.quality import golden_cms


def test_unexplained_difference_fails_and_explained_passes(tmp_path, monkeypatch):
    monkeypatch.setenv("OMOP_REPO_ROOT", str(tmp_path))
    result = {"visit dates": ({("P1", "2008-01-01", "2008-01-01")}, {("P1", "2008-01-01", "2008-01-01"),
                                                                    ("P1", "2008-02-01", "2008-02-03")}),
              "common facts": 3}
    ok, lines = golden_cms.evaluate(result)
    assert not ok and any("not explained" in line for line in lines)
    (tmp_path / "config" / "quality").mkdir(parents=True)
    (tmp_path / "config" / "quality" / "golden_etl_cms_de0.yaml").write_text(
        "differences:\n  visit dates:\n    - {side: ours, row: [P1, '2008-02-01', '2008-02-03'], why: a reason}\n")
    ok, lines = golden_cms.evaluate(result)
    assert ok and any("a reason" in line for line in lines)


def test_changed_lines_label_the_likely_reason():
    changed = [("P1", "2008-04-04", "99282", "procedure_occurrence", "procedure_occurrence", "2514434", "0"),
               ("P2", "2008-08-28", "78052", "observation", "condition_occurrence", "436962", "436962"),
               ("P1", "2009-02-08", "4254", "condition_occurrence", "condition_occurrence", "321319", "4232495")]
    lines = golden_cms.changed_lines(changed)
    assert "CPT-4 is not loaded" in lines[4]
    assert "observation / condition_occurrence" in lines[5] and "target domain differs" in lines[5]
    assert "newer vocabulary" in lines[6]
    assert golden_cms.changed_lines([]) == []
