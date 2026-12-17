import re

import numpy as np
import pandas as pd

from inventory.varnames import ColNames as C


retention_rate = 0.1015

CUSTOMS_COLUMNS = ['STYLE', 'PCS', 'FOB', 'REFERENCE', 'TAX_RATE']

PARAMETER_NAMES = ['importer', 'shipment_id', 'customs_id', 'rd', 'goods_total_cost_mx', 'customs_retention_mx',
                   'taxes_mx', 'sea_freight_mx', 'land_freight_mx', 'broker_fee_mx', 'broker_xe', 'other_charges_mx']


class ImportCostsError(Exception):
    """Raised when the inputs are inconsistent. `messages` lists what to check."""

    def __init__(self, messages):
        self.messages = [messages] if isinstance(messages, str) else list(messages)
        super().__init__('\n'.join(self.messages))


def style_to_style_number(x):
    x = x.split('-')[0]
    d = re.sub(r'[^0-9]', '', x)
    if len(d) > 3:
        return str(d)
    return x


def parse_other_charges(charges):
    """Parse 'po1&po2/amount,amount' into [[[po1, po2], amount], [['0'], amount]]. Empty means no charges."""
    charges = 0 if charges is None or charges != charges or str(charges).strip() == '' else charges
    lst = str(charges).split(',')
    for i in range(len(lst)):
        lst[i] = lst[i].split('/') if '/' in lst[i] else ['0', lst[i]]
        lst[i][0] = lst[i][0].split('&')
    return lst


def normalize_po(x):
    """Normalize a PO so numeric (112223, 112223.0) and alphanumeric ('112223a ') values compare equal as text."""
    s = str(x).strip().upper()
    return s[:-2] if s.endswith('.0') else s


def _compute_unit_other_charges(df, general_weight, other_charges):
    unit_charges = pd.Series([0] * len(df))
    df_pos = df[C.MOVEX_PO].map(normalize_po)
    for lst in other_charges:
        po_data_temp = []
        if lst[0][0] != '0':
            for num in lst[0]:
                po_data_temp.append(df[df_pos == normalize_po(num)])
            po_data = pd.concat(po_data_temp)
            total_po = po_data[C.RECEIVED] @ po_data[C.FOB]
            po_weight = po_data[C.FOB] / total_po
            unit_charges_i = pd.concat([df[C.MOVEX_PO], po_weight * float(lst[1])], axis=1)
            unit_charges += unit_charges_i.iloc[:, 1].fillna(0)
        else:
            unit_charges += general_weight * float(lst[1])
    return unit_charges


def _compute_unit_tax_and_retention(product_data, customs_data, taxes_mx, customs_retention_mx, broker_xe):
    if customs_data is None:
        zeros = pd.Series(0.0, index=product_data.index)
        return zeros, zeros.copy(), {}

    customs_data = customs_data.copy()
    customs_data['TOTAL_TAX_RATE'] = (customs_data['TAX_RATE'] + 1.008) * 1.16 - 1
    customs_table = product_data.merge(customs_data.rename({'FOB': 'FOB_CUSTOMS', 'STYLE': 'STYLE_NUMBER'},
                                                           axis=1), on='STYLE_NUMBER', how='left')
    customs_table_nans = customs_table.loc[customs_table['PCS'].isna(), 'STYLE_NUMBER']
    if len(customs_table_nans) > 0:
        raise ImportCostsError(f"The following styles were not matched in customs data: "
                               f"{sorted(set(customs_table_nans))}")
    estimated_taxes_mx = ((customs_data['PCS'] * customs_data['FOB']) @ customs_data['TOTAL_TAX_RATE']) * broker_xe
    tax_correction_factor = taxes_mx / estimated_taxes_mx
    unit_tax_mx = (customs_table['FOB_CUSTOMS'] * customs_table[C.PCS_PACK] *
                   customs_table['TOTAL_TAX_RATE'] * tax_correction_factor * broker_xe)
    estimated_retention_mx = (((customs_data['PCS'] * (customs_data['REFERENCE'] - customs_data['FOB']).clip(lower=0)) @
                               customs_data['TOTAL_TAX_RATE']) * broker_xe)
    retention_correction_factor = customs_retention_mx / estimated_retention_mx if estimated_retention_mx > 0 else 0
    unit_retention_mx = ((customs_table['REFERENCE'] - customs_table['FOB_CUSTOMS']).clip(lower=0) *
                         customs_table[C.PCS_PACK] * customs_table['TOTAL_TAX_RATE'] *
                         retention_correction_factor * broker_xe)
    factors = {'tax_correction_factor': tax_correction_factor,
               'retention_correction_factor': retention_correction_factor}
    return unit_tax_mx, unit_retention_mx, factors


def compute_import_costs(params: dict, customs_data: pd.DataFrame | None, product_data: pd.DataFrame,
                         costing_structure: dict, brand_net_payments: dict):
    """Returns (basic_cost, indicator, diagnostics). Raises ImportCostsError if inputs don't reconcile.
    customs_data=None means no customs data was uploaded: unit tax and unit retention are zero."""
    product_data = product_data.reset_index(drop=True).copy()
    if customs_data is not None:
        customs_data = customs_data.copy()
        customs_data['STYLE'] = customs_data['STYLE'].astype(str)

    importer = params['importer']
    goods_total_cost_mx = float(params['goods_total_cost_mx'])
    customs_retention_mx = float(params['customs_retention_mx'])
    taxes_mx = float(params['taxes_mx'])
    sea_freight_mx = float(params['sea_freight_mx'])
    land_freight_mx = float(params['land_freight_mx'])
    broker_fee_mx = float(params['broker_fee_mx'])
    broker_xe = float(params['broker_xe'])
    other_charges = parse_other_charges(params.get('other_charges_mx'))
    other_charges_mx_sum = sum([float(x[1]) for x in other_charges])
    total_payments_mx = (goods_total_cost_mx + taxes_mx + sea_freight_mx + land_freight_mx + broker_fee_mx +
                         other_charges_mx_sum)

    delta_factor = [1 + sum(costing_structure[x + "_" + y])
                    for x, y in zip(product_data[C.BRAND], product_data[C.PRODUCT])]
    unit_origin_cost_us = product_data[C.FOB] * delta_factor
    total_origin_invoice_us = product_data[C.RECEIVED] @ unit_origin_cost_us
    goods_xe = goods_total_cost_mx / total_origin_invoice_us
    unit_origin_cost_mx = unit_origin_cost_us * goods_xe

    unit_weight = unit_origin_cost_us / total_origin_invoice_us
    unit_freight_mx = (sea_freight_mx + land_freight_mx) * unit_weight

    transfer_commission_rate = 0.05 if importer == "Sense Intimate" else 0.04
    transfer_commission_mx = (product_data[C.RECEIVED] @ product_data[C.COST]) * transfer_commission_rate
    product_data['STYLE_NUMBER'] = [style_to_style_number(x) for x in product_data[C.STYLE]]
    unit_commission_mx = (broker_fee_mx + transfer_commission_mx) * unit_weight

    unit_tax_mx, unit_retention_mx, diagnostics = _compute_unit_tax_and_retention(
        product_data, customs_data, taxes_mx, customs_retention_mx, broker_xe)

    unit_other_charges_mx = _compute_unit_other_charges(product_data, unit_weight, other_charges)

    unit_basic_cost_mx = (unit_origin_cost_mx + unit_other_charges_mx + unit_freight_mx + unit_commission_mx +
                          unit_tax_mx + unit_retention_mx * retention_rate)
    net_wholesale_price = product_data[C.WHOLESALE_PRICE] * [brand_net_payments[x] for x in product_data[C.BRAND]]
    unit_margin = 1 - (unit_basic_cost_mx / 1.16) / net_wholesale_price

    basic_cost = pd.DataFrame({'RD': product_data[C.RD], 'UPC': product_data[C.UPC],
                               'STYLE': product_data[C.STYLE], 'QUANTITY': product_data[C.RECEIVED],
                               'FOB': product_data[C.FOB], 'COST_US': unit_basic_cost_mx / goods_xe,
                               'GOODS_MX': unit_origin_cost_mx, 'FREIGHT_MX': unit_freight_mx,
                               'COMMISSION_MX': unit_commission_mx, 'TAX_MX': unit_tax_mx,
                               'RETENTION_MX': unit_retention_mx * retention_rate,
                               'OTHER_CHARGES_MX': unit_other_charges_mx,
                               'COST_MX': unit_basic_cost_mx, 'COST_MX_NO_IVA': unit_basic_cost_mx /1.16,
                               'NET_WHOLESALE_PRICE': net_wholesale_price,
                               'MARGIN': unit_margin,})

    comparison = total_payments_mx + transfer_commission_mx + customs_retention_mx * retention_rate - \
        product_data[C.RECEIVED] @ unit_basic_cost_mx
    diagnostics['Difference Payments vs Basic Cost'] = comparison

    if abs(comparison) > 3 or np.isnan(comparison):
        comparisons = {
            "goods": goods_total_cost_mx - product_data[C.RECEIVED] @ unit_origin_cost_mx,
            "freight": (sea_freight_mx + land_freight_mx) - product_data[C.RECEIVED] @ unit_freight_mx,
            "commission": (broker_fee_mx + transfer_commission_mx) - product_data[C.RECEIVED] @ unit_commission_mx,
            "tax": taxes_mx - product_data[C.RECEIVED] @ unit_tax_mx,
            "retention": (customs_retention_mx * retention_rate -
                          product_data[C.RECEIVED] @ unit_retention_mx * retention_rate),
            "other charges": other_charges_mx_sum - product_data[C.RECEIVED] @ unit_other_charges_mx,
        }
        messages = [f"Difference between payments and basic cost: {comparison:.2f}"]
        messages += [f"Check the {name} values: {value:.2f}" for name, value in comparisons.items()
                     if abs(value) > 1 or np.isnan(value)]
        raise ImportCostsError(messages)

    basic_cost_save = basic_cost.copy()

    basic_cost['STYLE_NUMBER'] = product_data['STYLE_NUMBER']
    basic_cost['IMPORT_FACTOR'] = basic_cost['COST_US'] / unit_origin_cost_us

    wm = lambda x: np.average(x, weights=basic_cost.loc[x.index, 'QUANTITY'])

    indicator = basic_cost.groupby(['STYLE_NUMBER']).agg(QUANTITY=('QUANTITY', 'sum'),
                                                         GOODS_MX=('GOODS_MX', wm),
                                                         FREIGHT_MX=('FREIGHT_MX', wm),
                                                         COMMISSION_MX=('COMMISSION_MX', wm),
                                                         TAX_MX=('TAX_MX', wm),
                                                         RETENTION_MX=('RETENTION_MX', wm),
                                                         OTHER_CHARGES_MX=('OTHER_CHARGES_MX', wm),
                                                         COST_MX=('COST_MX', wm),
                                                         COST_MX_NO_IVA=('COST_MX_NO_IVA', wm),
                                                         NET_WHOLESALE_PRICE_MX=('NET_WHOLESALE_PRICE', wm),
                                                         MARGIN=('MARGIN', wm),
                                                         FOB=('FOB', wm),
                                                         IMPORT_FACTOR=('IMPORT_FACTOR', wm)).reset_index()
    indicator_weights = indicator['QUANTITY'] / indicator['QUANTITY'].sum()
    total_row = ['TOTAL', indicator['QUANTITY'].sum()]
    for col in ['GOODS_MX', 'FREIGHT_MX', 'COMMISSION_MX', 'TAX_MX', 'RETENTION_MX', 'OTHER_CHARGES_MX', 'COST_MX',
        'COST_MX_NO_IVA', 'NET_WHOLESALE_PRICE_MX', 'MARGIN', 'FOB', 'IMPORT_FACTOR']:
        total_row.append(indicator[col].dot(indicator_weights))

    indicator.loc[len(indicator)] = total_row

    if unit_other_charges_mx.sum() == 0:
        basic_cost_save.drop(columns='OTHER_CHARGES_MX', axis=1, inplace=True)
        indicator.drop(columns='OTHER_CHARGES_MX', axis=1, inplace=True)

    return basic_cost_save, indicator, diagnostics
