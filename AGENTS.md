# quant-data-kit

Shared data layer for quant research repos.

## Commands

```bash
pip install -e ".[akshare,dev]"
pytest -q
ruff check src tests
qdk-providers
```

## Related

- [quant-research-notes](../quant-research-notes)
- [quant-lab](../quant-lab)

## 研究数据维护

- 复现 CI 使用 README 的 requirements.lock 安装步骤。上面的开发安装包含可选 AKShare。无行情时先运行 qdk-providers；qdk-validate 需要自行准备的价格文件。
- Studio 的导入入口依赖 src/quant_data_kit/research_intake.py 和已配置的独立解释器。修改字段映射或返回结构时，对照 docs/RESEARCH_INTAKE.md，运行 python -m pytest -q tests/test_research_intake.py tests/test_research_dataset.py。
- 原件、质量问题与规范化版本分别保留。不要用静默填充、丢行或时间推断绕过用途检查。
