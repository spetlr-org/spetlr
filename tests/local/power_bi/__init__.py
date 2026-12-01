import pandas as pd
from pandas.testing import assert_frame_equal as _pd_assert_frame_equal


def _string_columns_to_object(df: pd.DataFrame) -> pd.DataFrame:
    """From pandas 3, text columns are inferred as StringDtype with NaN for
    missing values. SparkPandasDataFrame returns text as object columns with None,
    so convert expected data frames to that representation before comparing."""
    df = df.copy()
    for column in df.columns:
        if isinstance(df[column].dtype, pd.StringDtype):
            values = df[column].astype(object)
            df[column] = values.where(values.notna(), None)
    return df


def assert_frame_equal(left: pd.DataFrame, right: pd.DataFrame, **kwargs) -> None:
    _pd_assert_frame_equal(
        _string_columns_to_object(left), _string_columns_to_object(right), **kwargs
    )
