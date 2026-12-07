import os
import numpy as np
import pandas as pd
import streamlit as st
from datetime import datetime

from inventory.common_app import create_and_save_br_summary_table, filter_active_logs, convert_numeric_id_cols_to_text
from inventory.varnames import ColNames as C

def get_all_csv_files_in_directory(directory_path):
    if not os.path.isdir(directory_path):
        raise FileNotFoundError(f"{directory_path} is not a valid directory.")

    return [
        os.path.join(directory_path, f)
        for f in os.listdir(directory_path)
        if os.path.isfile(os.path.join(directory_path, f)) and (f.lower().endswith('.csv') | f.lower().endswith('.xlsx'))
    ]

def read_temp_files(temp_files):
    po_dfs = []
    for temp_file in temp_files:
        filename = temp_file.lower()
        if filename.endswith(".xlsx"):
            po_dfs.append(pd.read_excel(temp_file))
        elif filename.endswith(".csv"):
            df = pd.read_csv(temp_file, encoding="latin1")
            df.columns = df.columns.str.replace("\u00ef\u00bb\u00bf", "", regex=False)  # strip UTF-8 BOM
            po_dfs.append(df)
        else:
            st.error(f"Unsupported file type: {filename}")
            st.stop()  # Stop the script immediately
    po_df = pd.concat(po_dfs, ignore_index=True)
    return po_df


def read_files(sp, temp_paths, log_id):
    config = sp.read_json("config/config.json")
    inventory_df = sp.read_csv('INVENTARIO/SNAPSHOTS/INVENTARIO.csv')
    if sp.is_local:
        BASE_DIR = os.path.dirname(os.path.abspath(__file__))
        po_read_path = os.path.join(BASE_DIR, "../../files/drag_and_drop")  ##for local debugging
        temp_paths = get_all_csv_files_in_directory(po_read_path)
    po_df = read_temp_files(temp_paths)
    sp.save_csv(po_df, f"logs/FILES/{log_id}.csv")
    po_type = auto_assign_po_type(po_df)
    cols_rename = {k: v for k, v in config[f'{po_type.lower()}_rename'].items() if k in po_df.columns}
    po_df = po_df.rename(columns=cols_rename)
    if po_type in config.get("customers"):
        matching_options = [C.RD, C.MOVEX_PO, C.WAREHOUSE_CODE, C.SKU, C.UPC, C.STYLE]
        matching_columns = auto_assign_matching_columns(po_df, matching_options)
        cols = [*matching_columns, *[c for c in cols_rename.values() if c not in matching_options]]
        action = 'withdrawal'
    else: # po_type == 'supplier':
        matching_columns = ['index']
        cols = list(cols_rename.values())
        action = 'purchase'
    for df in [po_df, inventory_df]:
        convert_numeric_id_cols_to_text(df, [C.WAREHOUSE_CODE, C.UPC, C.SKU, C.MOVEX_PO])
    return ((po_df.reset_index()
             .sort_values(by=matching_columns)[cols]
             .reset_index(drop=True)),
            inventory_df, config, po_type, matching_columns, action)

def auto_assign_po_type(df):
    if '# Prov' in df.columns:
        return 'liverpool'
    elif 'Num. Prov' in df.columns:
        return 'suburbia'
    elif 'FACTORY' in df.columns:
        return 'supplier'
    elif 'OC_NUM' in df.columns:
        return 'interno'
    elif 'Promoda Code' in df.columns:
        return 'promoda'
    else:
        st.error("Error: File must contain at least one of the following columns: # Prov, Num. Prov, FACTORY, OC_NUM, or Promoda Code.")
        st.stop()

def auto_assign_matching_columns(df, lst):
    stop_cols = [C.WAREHOUSE_CODE, C.SKU, C.UPC, C.STYLE]
    matching_columns = []
    for col in lst:
        if col in df.columns:
            matching_columns.append(col)
            if col in stop_cols:
                return matching_columns
    st.error("Error: File must contain at least one of the following columns: WAREHOUSE_CODE, SKU, UPC, or STYLE.")
    st.stop()

def validate_all_po_codes_in_inventory(inv_mask, po_sku_cols, non_existing):
    if inv_mask.sum() == 0:
        non_existing.append(po_sku_cols.drop_duplicates())

def allocate_stock(po, inventory, cols):
    code_combinations = po[cols].drop_duplicates().itertuples(index=False, name=None)
    delivered = []
    non_existing = []
    for values in code_combinations:
        po_mask = np.logical_and.reduce([(po[c] == v) for c, v in zip(cols, values)])
        inv_mask = np.logical_and.reduce([(inventory[c] == v) for c, v in zip(cols, values)])
        po_sku = po[po_mask]
        validate_all_po_codes_in_inventory(inv_mask, po_sku[cols], non_existing)
        inventory_sku = inventory[inv_mask]
        demand = po_sku[C.ORDERED].sum()
        mask = inventory_sku[C.WAREHOUSE].isin(['on_order', 'inactive'])
        inventory_sku = inventory_sku[~mask].copy()
        stock = inventory_sku[C.INVENTORY].sum()
        if stock >= demand:
            delivered_sku = po_sku[C.ORDERED]
        else:
            demand_store = po_sku[C.ORDERED].values
            delivered_sku = np.zeros_like(demand_store)
            while stock > 0:
                allocate_i = (demand_store == demand_store.max()).astype(int)
                if allocate_i.sum() >= stock:
                    indices = np.flatnonzero(allocate_i)  # [1, 3, 4]
                    keep_indices = indices[:int(stock)]  # [1, 3]
                    allocate_i = np.zeros_like(allocate_i)
                    allocate_i[keep_indices] = 1
                delivered_sku += allocate_i
                demand_store -= allocate_i
                stock -= allocate_i.sum()
        delivered.append(delivered_sku)
    if len(non_existing) > 0:
        st.error(f"""The following codes were not found in inventory:""")
        st.table(pd.concat(non_existing))
        st.stop()
    return np.concatenate(delivered)


def save_checklist(sp, po_style, po_store, techsmart, config, po_nums_abbrev, files_save_path):
    cols = config['checklist_columns']
    checklist = po_style[cols]
    dfs = [checklist, po_store, techsmart]
    sheet_names = ["CHECKLIST", "TIENDA", "TECHSMART"]
    checklist_path = f"{files_save_path}/Checklist_{po_nums_abbrev}.xlsx"
    sp.save_multiple_dfs_to_excel(dfs, sheet_names, checklist_path, auto_adjust_columns=True)


def update_billing_record(sp, po_style, customer, delivery_date, config, txn_key, log_id):
    br_columns = config["br_columns"]
    dn_discounts = config["dn_discounts"].get(customer, 0)
    br = sp.read_csv('FACTURACION/FACTURACION.csv')
    po_br = po_style.copy().sort_values(by=[C.PO_NUM])
    po_br[C.DELIVERY_DATE] = datetime.strptime(delivery_date, "%m/%d/%Y")
    po_br[C.KEY] = txn_key[0] if txn_key else np.nan
    po_br[C.CUSTOMER] = customer.title()
    po_br[C.SUBTOTAL] = po_br[C.DELIVERED] * po_br[C.WHOLESALE_PRICE] if txn_key == "V" else 0
    po_br[C.DISCOUNT] = po_br[C.SUBTOTAL] * dn_discounts
    po_br[C.SUBTOTAL_NET] = po_br[C.SUBTOTAL] - po_br[C.DISCOUNT]
    po_br[C.VAT] = po_br[C.SUBTOTAL_NET] * 1.16
    po_br[C.SUBTOTAL_COST]= po_br[C.DELIVERED] * po_br[C.COST]
    po_br[C.LOG_ID] = log_id
    bru = pd.concat([br, po_br], ignore_index=True)[br_columns]
    bru[C.DELIVERY_DATE] = pd.to_datetime(bru[C.DELIVERY_DATE]).dt.date
    sp.save_csv(bru, 'FACTURACION/FACTURACION.csv')
    create_and_save_br_summary_table(sp, bru, config)



def append_log_id(lst, log_id):
        if not isinstance(lst, list):
            lst = lst.strip("[]").split(",")
        return lst.append(log_id)

def save_raw_po_and_create_file_paths(sp, customer, delivery_date, po, po_nums, log_id):
    po_save_path = f"OC/RAW/{customer.title()}"
    sp.create_folder_path(po_save_path)
    for po_num in po_nums:
        if st.session_state.get("ignore_processed", False):
            prev_po = sp.read_csv(f"{po_save_path}/{po_num}.csv")
            po_concat = pd.concat([prev_po, po], ignore_index=True).drop_duplicates([C.STORE_ID, C.STYLE], keep="last")
            sp.save_csv(po_concat, f"{po_save_path}/{po_num}.csv")
        else:
            sp.save_csv(po[po[C.PO_NUM].astype(str) == po_num], f"{po_save_path}/{po_num}.csv")
    po_num = "_".join(po_nums)
    files_save_path = f"OC/{customer.title()}/{delivery_date.split('/')[2]}/{delivery_date.split('/')[0]}/{log_id}_{str(po_num)}"
    if len(files_save_path) > 75:
        files_save_path = files_save_path[:75].rsplit("_", 1)[0] + "_and_more"
    sp.create_folder_path(files_save_path)
    return files_save_path

def add_dash_before_size(style_col, config):
    style_col = style_col.str.replace(" ", "")
    sizes = config.get("sizes")
    sizes = sorted(sizes, key=len, reverse=True)

    def transform(s):
        base, last = s.rsplit('-', 1) if '-' in s else ('', s)
        if len(last) == 1 and last.isnumeric():
            last = last.zfill(2)
        elif len(last) == 4 and last[-1].isnumeric():
            last = last[:-1] + last[-1].zfill(2)
        if last in sizes:
            return base + '-' + last
        for size in sizes:
            if last.endswith(size):
                prefix = base + '-' if base else ''
                if len(last) == 5:
                    return prefix + last[:3] + '-' + last[3:]
                return prefix + last[:-len(size)] + '-' + size
        return s
    return [transform(style) for style in style_col]








