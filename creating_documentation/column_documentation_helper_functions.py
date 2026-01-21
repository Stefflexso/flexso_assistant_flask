import pandas as pd
import json

def get_type_of_asset(json_asset_ds: dict) -> str:
    type_of_asset = list(json_asset_ds.keys())[0]
    return type_of_asset

def get_technical_name_of_asset(json_asset_ds: dict, type_of_asset: str) -> str:
    technical_name_of_asset = list(json_asset_ds[type_of_asset].keys())[0]
    return technical_name_of_asset

def get_enduser_name_of_asset(json_asset_ds: dict, type_of_asset: str, technical_name_of_asset: str) -> str:
    key_value_enduser_name = list(json_asset_ds[type_of_asset][technical_name_of_asset].keys())[1]
    enduser_name_of_asset = json_asset_ds[type_of_asset][technical_name_of_asset][key_value_enduser_name]
    return enduser_name_of_asset

def get_main_content_of_asset(json_asset_ds: dict, type_of_asset: str, technical_name_of_asset: str) -> dict:
    main_content_of_asset = json_asset_ds[type_of_asset][technical_name_of_asset]['contents']
    return main_content_of_asset

def get_metadata_of_asset_df(main_content_of_asset: dict) -> pd.DataFrame:

    metadata_of_asset = main_content_of_asset['metadata']
    metadata_of_asset_df = pd.DataFrame.from_dict(metadata_of_asset, orient="index")
    metadata_of_asset_df.reset_index(inplace=True)

    return metadata_of_asset_df

def get_source_target_of_tf_flow(main_content_of_asset: dict) -> pd.DataFrame:

    processes = main_content_of_asset["processes"]
    
    return list(processes.keys())

#input should be a dict which has as outer keys the column names and as values the details of the column
def create_pd_column_documentation(dict_columns: dict) -> pd.DataFrame:

    df = pd.DataFrame.from_dict(dict_columns, orient="index")
    df.reset_index(inplace=True)
    df.rename(columns={"index": "Column Name"}, inplace=True)
    df_reordered = df[["Column Name", "@EndUserText.label", "key", "notNull", "type", "length", "precision", "scale", "default"]]
    
    df_sorted = df_reordered.sort_values(by=["key", "notNull", "type", "Column Name"], ascending=[False, False, True, True])

    df_sorted["key"] = df_sorted["key"].fillna(False)
    df_sorted["notNull"] = df_sorted["notNull"].fillna(False)
    df_sorted["length"] = df_sorted["length"].fillna("N/A")
    df_sorted["precision"] = df_sorted["precision"].fillna("N/A")
    df_sorted["scale"] = df_sorted["scale"].fillna("N/A")
    df_sorted["default"] = df_sorted["default"].fillna("N/A")
    df_sorted = df_sorted.reset_index(drop=True)

    df_sorted["llm_explanation"] = ""
    df_sorted["further_explanation"] = ""

    return df_sorted