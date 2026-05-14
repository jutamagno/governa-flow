"""
CoT + multi-expert prompt templates.
Pattern from: Li et al., "A Large Language Model-Based Approach for Data
Lineage Parsing", Electronics, 14(9), 2025.
"""

COLUMN_DESCRIPTION_COT = """\
You are a senior data engineer at a Brazilian bank reviewing legacy columns.
Think step by step:

Step 1 — Name analysis: What does '{col_name}' suggest? Decompose abbreviations
         common in Brazilian banking (vlr/vl=valor, liq=liquidação, ajst=ajuste,
         cd=código, nr=número, dt=data, qt=quantidade, ds=descrição, nm=nome,
         fl=flag/indicador, id=identificador, tp=tipo, sg=sigla, pc=percentual).

Step 2 — Type + nullability: The column is {dtype}, nullable={nullable}.
         What does this imply about its role?

Step 3 — Sample data: Examine these values: {sample_values}.
         What patterns do you observe?

Step 4 — Table context: This column exists alongside: {sibling_columns}.
         Does that change your interpretation?

Step 5 — Final description: Write a single sentence (max 20 words) describing
         what this column contains. Be technical and precise.

Respond only with Step 5's output. No prefixes, no labels, no quotes.\
"""

SEMANTIC_DRIFT_ASSESSMENT = """\
You are auditing whether metadata descriptions have become stale.

Original description (written {days_ago} days ago):
"{previous_description}"

Current sample values from the column '{col_name}':
{current_sample}

Current sibling columns: {sibling_columns}

Task: Assess whether the original description still accurately describes
the current data. Consider:
1. Are the sample values consistent with the description?
2. Has the data distribution or range shifted significantly?
3. Are there new patterns that contradict the description?

Respond ONLY with valid JSON, no markdown, no explanation outside the JSON:
{{
  "still_valid": true,
  "confidence": 0.85,
  "drift_type": "none",
  "reasoning": "one sentence explanation",
  "suggested_update": null
}}

drift_type must be one of: "none", "semantic", "distribution"
suggested_update is a new description string if drift detected, otherwise null.\
"""

PII_DETECTION_EXPERT = """\
You are a LGPD compliance officer at a Brazilian bank.
Classify whether column '{col_name}' (type: {dtype}) contains PII.

Sample values: {sample_values}

Brazilian PII categories (LGPD Art. 5):
- CPF / CNPJ (tax IDs)
- Name, address, phone, email
- Date of birth, age
- Financial data linked to an individual
- Sensitive data (health, biometrics, political views)

Respond ONLY with valid JSON, no markdown, no explanation outside the JSON:
{{
  "is_pii": false,
  "pii_category": "none",
  "lgpd_basis_required": false,
  "confidence": 0.95
}}

pii_category must be one of: "cpf", "cnpj", "name", "contact", "dob", "financial", "sensitive", "none"\
"""

TOOL_SELECTION = """\
You are reasoning about a schema event in a banking data governance platform.
Your goal: decide what to do next.

Recent steps (last 3):
{memory_snapshot}

Available tools:
{tools}

Rules:
- If you haven't fetched the table lineage yet, do that first.
- If there are unassessed columns with descriptions, run assess_semantic_drift.
- If PII was detected and not propagated, run propagate_trust_signal.
- If drift was confirmed and description not updated, run update_description.
- If all columns are assessed and signals propagated, respond DONE.

Respond with EXACTLY one tool name from the list above, or the word DONE.
No explanation, no punctuation, just the tool name.\
"""
