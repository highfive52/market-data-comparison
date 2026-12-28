import pandas as pd
from databricks.sdk.errors import DatabricksError
from sec.retrieval import search_sec_filings
from sec.synthesis import synthesize_sec_answer

import streamlit as st


def _result_to_dataframe(result: dict) -> pd.DataFrame:
    manifest = result.get("manifest") or {}
    columns = [col["name"] for col in manifest.get("columns") or []]
    data_array = (result.get("result") or {}).get("data_array") or []
    if not columns and data_array:
        columns = [f"col_{i}" for i in range(len(data_array[0]))]
    return pd.DataFrame(data_array, columns=columns)


st.title("SEC Filing Research")

st.write(
    """
    Research company disclosures across SEC filings using natural-language
    questions and evidence retrieved from the indexed filing corpus.
    """
)

st.divider()

st.subheader("Research question")

with st.form("sec_research_form"):
    question = st.text_area(
        "Ask a question about company disclosures",
        value=(
            "What were Apple's total net sales, and how did they change year over year?"
        ),
        height=100,
    )

    with st.expander("Advanced search options"):
        col1, col2 = st.columns(2)

        with col1:
            selected_tickers = st.multiselect(
                "Companies",
                options=[
                    "AAPL",
                    "MSFT",
                    "NVDA",
                    "AMD",
                    "META",
                    "AMZN",
                    "GOOGL",
                    "TSLA",
                ],
                placeholder="All companies",
            )

        with col2:
            selected_forms = st.multiselect(
                "Filing types",
                options=["10-K", "10-Q"],
                placeholder="All filing types",
            )

        result_limit = st.slider(
            "Maximum retrieved records",
            min_value=3,
            max_value=20,
            value=10,
        )

    submitted = st.form_submit_button(
        "Search filings",
        type="primary",
        use_container_width=True,
    )

if submitted:
    cleaned_question = question.strip()
    if not cleaned_question:
        st.warning("Enter a research question before searching.")
    else:
        st.session_state["sec_research_question"] = cleaned_question
        st.session_state["sec_research_filters"] = {
            "tickers": selected_tickers,
            "forms": selected_forms,
            "result_limit": result_limit,
        }
        st.session_state["sec_research_result"] = None
        st.session_state["sec_research_evidence"] = None
        st.session_state["sec_research_answer"] = None
        st.session_state["sec_research_error"] = None

        try:
            with st.spinner("Searching SEC filings..."):
                result = search_sec_filings(
                    question=cleaned_question,
                    result_limit=result_limit,
                    tickers=selected_tickers,
                    forms=selected_forms,
                )

            evidence = _result_to_dataframe(result)
            st.session_state["sec_research_result"] = result
            st.session_state["sec_research_evidence"] = evidence

            with st.spinner("Synthesizing answer from retrieved evidence..."):
                st.session_state["sec_research_answer"] = synthesize_sec_answer(
                    question=cleaned_question,
                    evidence=evidence,
                )
        except (DatabricksError, OSError, RuntimeError, ValueError) as exc:
            st.session_state["sec_research_error"] = f"{type(exc).__name__}: {exc}"
            st.exception(exc)

# Results area
if st.session_state.get("sec_research_question"):
    st.divider()
    st.subheader("Research results")

    if st.session_state.get("sec_research_error"):
        st.error(
            f"SEC filing research failed: {st.session_state['sec_research_error']}"
        )

    elif st.session_state.get("sec_research_evidence") is not None:
        evidence = st.session_state["sec_research_evidence"]
        answer_tab, evidence_tab = st.tabs(["Answer", "Retrieved Evidence"])

        with answer_tab:
            st.markdown(
                st.session_state.get("sec_research_answer")
                or "No synthesized answer available."
            )

        with evidence_tab:
            st.caption(f"Retrieved {len(evidence)} records for this question.")
            st.dataframe(
                evidence,
                use_container_width=True,
                hide_index=True,
            )

    else:
        st.info("Submit a question to retrieve SEC filing evidence.")
