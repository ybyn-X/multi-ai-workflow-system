from engine.registry import register_node


def _cell(value):
    return str(value if value is not None else "NULL").replace("|", r"\|").replace("\n", " ")


@register_node("shared.format_data_report")
def format_data_report(state: dict, ctx) -> dict:
    sections = ["# 数据分析报告", state["user_query"], "## 洞察", state["analysis"]]
    if state.get("sql_error"):
        sections.extend(["## 查询错误", state["sql_error"]])
    rows = state.get("sql_result", [])
    if rows:
        columns = list(rows[0])
        lines = ["| " + " | ".join(map(_cell, columns)) + " |", "| " + " | ".join(["---"] * len(columns)) + " |"]
        for row in rows[:20]:
            lines.append("| " + " | ".join(_cell(row.get(c)) for c in columns) + " |")
        sections.extend([f"## 查询结果（共 {len(rows)} 行，显示 {min(20, len(rows))} 行）", "\n".join(lines)])
    sections.extend(["## 执行的 SQL", "```sql\n" + state["generated_sql"] + "\n```"])
    return {"final_report": "\n\n".join(sections)}


@register_node("shared.format_pi_report")
def format_pi_report(state: dict, ctx) -> dict:
    result = state["pi_result"]
    files = "\n".join(f"- `{name}`" for name in result["changed_files"]) or "工作区没有文件变更。"
    return {"final_report": f"# 代码任务报告\n\n{result['answer']}\n\n## 改动文件\n\n{files}"}
