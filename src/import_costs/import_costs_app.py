"""Import costs app. Run with: streamlit run src/import_costs/import_costs_app.py"""
import pathlib
import sys

sys.path.append(str(pathlib.Path(__file__).parent.parent))

import pandas as pd
import streamlit as st
from sharepoint_api.sharepoint_client import SharePointClient

from import_costs.costs import CUSTOMS_COLUMNS, PARAMETER_NAMES, ImportCostsError, compute_import_costs, \
    parse_other_charges

CUSTOMS_TEMPLATE_PATH = pathlib.Path(__file__).parent / 'customs_template.xlsx'
CUSTOMS_DTYPES = {'STYLE': 'str', 'PCS': 'float', 'FOB': 'float', 'REFERENCE': 'float', 'TAX_RATE': 'float'}


@st.cache_resource
def get_client(site):
    return SharePointClient(site=site)


AMOUNT_LABELS = {}


def _parse_amount(text):
    """'156,934.52' -> 156934.52. Empty is 0. Returns None if it isn't a non-negative number."""
    text = (text or '').replace(',', '').replace('$', '').strip()
    if not text:
        return 0.0
    try:
        value = float(text)
    except ValueError:
        return None
    return value if value >= 0 else None


def _format_amount(key, decimals):
    value = _parse_amount(st.session_state[key])
    if value is not None:
        st.session_state[key] = f"{value:,.{decimals}f}"


def amount_input(container, label, key, decimals=2):
    """Text field for amounts: shows thousands separators and has no +/- buttons."""
    AMOUNT_LABELS[key] = label
    text = container.text_input(label, key=key, placeholder=f"{0:.{decimals}f}",
                                on_change=_format_amount, args=(key, decimals))
    return _parse_amount(text)


def parameters_section():
    params = {}

    st.subheader("1. Shipment")
    c1, c2, c3, c4 = st.columns(4)
    params['importer'] = c1.selectbox(
    "Importer",
    options=["Operadora Jadoz", "Sense Intimate", "BSD Hoy", "Mesader"],
    index=None,
    placeholder="Select an importer",)
    params['shipment_id'] = c2.text_input("Shipment ID", placeholder="ex. IS-26060")
    params['customs_id'] = c3.text_input("Customs ID", placeholder="ex. JOSM4")
    params['rd'] = c4.text_input("RD", placeholder="ex. B26B").strip()

    st.subheader("2. Goods and customs (MXN)")
    c1, c2, c3 = st.columns(3)
    params['goods_total_cost_mx'] = amount_input(c1, "Goods total cost", 'goods_total_cost_mx')
    params['taxes_mx'] = amount_input(c2, "Taxes", 'taxes_mx')
    params['customs_retention_mx'] = amount_input(c3, "Customs retention", 'customs_retention_mx')

    st.subheader("3. Freight and broker")
    c1, c2, c3, c4 = st.columns(4)
    params['sea_freight_mx'] = amount_input(c1, "Sea freight (MXN)", 'sea_freight_mx')
    params['land_freight_mx'] = amount_input(c2, "Land freight (MXN)", 'land_freight_mx')
    params['broker_fee_mx'] = amount_input(c3, "Broker fee (MXN)", 'broker_fee_mx')
    params['broker_xe'] = amount_input(c4, "Broker exchange rate", 'broker_xe', decimals=4)

    st.subheader("4. Other charges")
    params['other_charges_mx'] = st.text_input(
        "Other charges (MXN)",
        placeholder="ex. 1500, 12345&12346/800",
        help="Comma separated amounts. An amount applied to everything is just the number. "
             "To assign an amount to specific Movex POs use PO/amount, joining several POs with &.",
    ).strip()
    return params


def validate_parameters(params):
    errors = [f"{label} must be a non-negative number" for key, label in AMOUNT_LABELS.items()
              if params[key] is None]
    if errors:
        return errors
    if not params['rd'] or len(params['rd']) < 4:
        errors.append("Enter a valid RD (ex. B26B)")
    if params['goods_total_cost_mx'] <= 0:
        errors.append("Goods total cost must be greater than zero")
    if params['broker_xe'] <= 0:
        errors.append("Broker exchange rate must be greater than zero")
    try:
        for pos, amount in parse_other_charges(params['other_charges_mx']):
            float(amount)
            if pos[0] != '0':
                for po in pos:
                    if not po.strip().isalnum():
                        raise ValueError(po)
    except (ValueError, IndexError):
        errors.append("Other charges format is invalid")
    return errors


def customs_section():
    st.subheader("5. Customs data")
    st.download_button("⬇️ Download customs template", data=CUSTOMS_TEMPLATE_PATH.read_bytes(),
                       file_name="customs.xlsx",
                       mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    uploaded = st.file_uploader("Upload customs data", type=["xlsx"])

    if uploaded is None:
        st.info("No customs data uploaded: unit tax and unit retention will be zero.")
        return None

    customs = pd.read_excel(uploaded, dtype={'STYLE': str})
    missing = [c for c in CUSTOMS_COLUMNS if c not in customs.columns]
    if missing:
        st.error(f"Customs file is missing columns: {missing}. Use the template.")
        st.stop()
    customs = customs[CUSTOMS_COLUMNS].dropna(how='all').astype(CUSTOMS_DTYPES)

    edited = st.data_editor(
        customs,
        num_rows="dynamic",
        use_container_width=True,
        hide_index=True,
        key=f"customs_editor_{uploaded.file_id}",
        column_config={
            'STYLE': st.column_config.TextColumn(required=True),
            'PCS': st.column_config.NumberColumn(min_value=0, format="%d"),
            'FOB': st.column_config.NumberColumn(min_value=0, format="%.2f"),
            'REFERENCE': st.column_config.NumberColumn(min_value=0, format="%.2f"),
            'TAX_RATE': st.column_config.NumberColumn(min_value=0, format="%.4f"),
        },
    )
    return edited.dropna(how='all').reset_index(drop=True)


def validate_customs(customs):
    if customs is None:
        return []
    if customs.empty:
        return ["Customs data is empty. Remove the file if there is no customs data."]
    incomplete = customs[customs[CUSTOMS_COLUMNS].isna().any(axis=1)]
    if not incomplete.empty:
        return [f"Customs data has empty cells in styles: {incomplete['STYLE'].fillna('').tolist()}"]
    return []


def run(params, customs):
    rd = params['rd']
    with st.spinner("Reading purchases and config from SharePoint..."):
        invoc = get_client('invoc')
        product_data = invoc.read_excel(f"COMPRAS/{rd[:3]}.xlsx")
        product_data = product_data[product_data["RD"] == rd].reset_index(drop=True)
        config = invoc.read_json("config/config.json")
        costing_structure = config["brand_product_categories"]
        brand_net_payments = config.get('brand_net_payments')

    if product_data.empty:
        st.error(f"RD {rd} not found in COMPRAS/{rd[:3]}.xlsx")
        st.stop()

    try:
        basic_cost, indicator, diagnostics = compute_import_costs(params, customs, product_data, costing_structure, brand_net_payments)
    except ImportCostsError as e:
        st.error("\n\n".join(e.messages))
        st.stop()

    with st.spinner("Saving files to SharePoint..."):
        sp = get_client('servoreso')
        output_folder = f'/Imports/Files/{rd[:-1]}/{rd}'
        sp.create_folder_path(output_folder)
        parameters = pd.DataFrame({'input': PARAMETER_NAMES, 'value': [params[k] for k in PARAMETER_NAMES]})
        if customs is not None:
            sp.save_excel(customs, f"{output_folder}/customs_data_{rd}.xlsx")
        sp.save_excel(parameters, f"{output_folder}/parameters_{rd}.xlsx")
        sp.save_excel(basic_cost, f"{output_folder}/basic_cost_{rd}.xlsx")
        sp.save_excel(indicator, f"{output_folder}/indicator_{rd}.xlsx")

    st.success(f"Done. Files saved in SharePoint: `{output_folder}`")
    st.caption(" · ".join(f"{k}: {v:.4f}" for k, v in diagnostics.items()))
    st.subheader("Indicator")
    st.dataframe(indicator, use_container_width=True, hide_index=True)
    st.subheader("Basic cost")
    st.dataframe(basic_cost, use_container_width=True, hide_index=True)


def main():
    st.set_page_config(page_title="Import Costs", layout="wide")
    st.title("🚢 Import Costs")

    params = parameters_section()
    st.divider()
    customs = customs_section()
    st.divider()

    if st.button("Compute costs", type="primary"):
        errors = validate_parameters(params) + validate_customs(customs)
        if errors:
            for error in errors:
                st.error(error)
            st.stop()
        run(params, customs)


main()
