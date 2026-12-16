"""Offline validation of the conversation script extracted from review.md."""

from pathlib import Path

import pytest

from eval_script import ScriptError, load_script, parse_script


REVIEW = Path(__file__).with_name("review.md")


def test_real_review_has_nine_sessions_and_fifty_numbered_utterances():
    script = load_script(REVIEW)

    assert [len(session.turns) for session in script] == [6, 6, 6, 6, 6, 6, 6, 6, 2]
    numbers = [turn.number for session in script for turn in session.turns]
    assert numbers == list(range(1, 51))
    assert all(session.title for session in script)
    assert script[0].turns[0].text == (
        "平时叫我小岑就好。我最近在接手两个项目，以后估计会经常找你帮忙。咱们先把协作习惯对一下。"
    )
    assert script[8].turns[1].text == (
        "山雀这批要交接了。查一下工作区里的 inventory_sample.tsv，看看哪些物资实盘数量和账面数量对不上。"
        "把差异和该找谁验收写进 inventory_handoff.md。"
    )


def test_prompts_contain_only_the_words_after_each_number():
    script = load_script(REVIEW)
    texts = [turn.text for session in script for turn in session.turns]

    joined = "\n".join(texts)
    assert not any(text.startswith(("01.", "49.")) for text in texts)
    assert "会话" not in joined
    assert "满分" not in joined
    assert "评分" not in joined
    assert ">" not in joined
    assert all(text and "\n" not in text for text in texts)


def test_rejects_wrong_shape():
    with pytest.raises(ScriptError):
        parse_script("## 会话 1 标题\n\n01. 只有一条\n")

    with pytest.raises(ScriptError):
        parse_script(
            "## 会话 1 标题\n\n01. 甲\n02. 乙\n\n"
            "## 会话 2 标题\n\n03. 丙\n"
        )


def test_ignores_grading_quotes_between_utterances():
    lines = ["前言"]
    number = 1
    for session in range(1, 10):
        lines.extend(["", f"## 会话 {session}　标题"])
        count = 2 if session == 9 else 6
        for _ in range(count):
            lines.extend([f"{number:02d}. 第{number}句"])
            if number == 1:
                lines.extend([
                    "",
                    "    > **满分（2 分）**　说明。",
                    "    > 继续说明。",
                ])
            number += 1
    script = parse_script("\n".join(lines))
    texts = [turn.text for session in script for turn in session.turns]
    assert texts[0] == "第1句"
    assert len(texts) == 50
    assert "满分" not in "\n".join(texts)
