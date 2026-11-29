from __future__ import annotations

from dataclasses import dataclass
from typing import Any, FrozenSet, Optional

from pyspark.sql.types import (
    DataType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


@dataclass(frozen=True)
class FieldRule:
    """Validation contract for a single feature field."""

    spark_type: DataType
    nullable: bool = True
    default: Optional[Any] = None
    allowed_values: Optional[FrozenSet[str]] = None
    min_value: Optional[float] = None
    max_value: Optional[float] = None
    description: str = ""


class CreditSchema:
    """Central feature contract and PySpark StructType builder for CreditFlow."""

    DEFAULT_RULES: dict[str, FieldRule] = {
        "AMT_CREDIT": FieldRule(DoubleType(), nullable=False, min_value=0.0),
        "AMT_ANNUITY": FieldRule(DoubleType(), nullable=False, min_value=0.0),
        "AMT_GOODS_PRICE": FieldRule(DoubleType(), nullable=True, min_value=0.0),
        "AMT_INCOME_TOTAL": FieldRule(DoubleType(), nullable=False, min_value=0.0),
        "OBS_30_CNT_SOCIAL_CIRCLE": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "DEF_30_CNT_SOCIAL_CIRCLE": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "OBS_60_CNT_SOCIAL_CIRCLE": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "DEF_60_CNT_SOCIAL_CIRCLE": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "AMT_REQ_CREDIT_BUREAU_HOUR": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "AMT_REQ_CREDIT_BUREAU_DAY": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "AMT_REQ_CREDIT_BUREAU_WEEK": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "AMT_REQ_CREDIT_BUREAU_MON": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "AMT_REQ_CREDIT_BUREAU_QRT": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "AMT_REQ_CREDIT_BUREAU_YEAR": FieldRule(DoubleType(), nullable=True, default=0.0, min_value=0.0),
        "EXT_SOURCE_1": FieldRule(DoubleType(), nullable=True, min_value=0.0, max_value=1.0),
        "EXT_SOURCE_2": FieldRule(DoubleType(), nullable=True, min_value=0.0, max_value=1.0),
        "EXT_SOURCE_3": FieldRule(DoubleType(), nullable=True, min_value=0.0, max_value=1.0),
        "DAYS_BIRTH": FieldRule(IntegerType(), nullable=False, max_value=-1),
        "DAYS_EMPLOYED": FieldRule(IntegerType(), nullable=False),
        "DAYS_REGISTRATION": FieldRule(DoubleType(), nullable=False),
        "DAYS_ID_PUBLISH": FieldRule(IntegerType(), nullable=False),
        "DAYS_LAST_PHONE_CHANGE": FieldRule(DoubleType(), nullable=True, default=0.0),
        "NAME_CONTRACT_TYPE": FieldRule(
            StringType(),
            nullable=False,
            allowed_values=frozenset({"Cash loans", "Revolving loans"}),
        ),
        "CODE_GENDER": FieldRule(
            StringType(),
            nullable=False,
            allowed_values=frozenset({"M", "F", "XNA"}),
        ),
        "FLAG_OWN_CAR": FieldRule(
            StringType(),
            nullable=False,
            allowed_values=frozenset({"Y", "N"}),
        ),
        "FLAG_OWN_REALTY": FieldRule(
            StringType(),
            nullable=False,
            allowed_values=frozenset({"Y", "N"}),
        ),
        "CNT_CHILDREN": FieldRule(IntegerType(), nullable=False, min_value=0.0),
        "CNT_FAM_MEMBERS": FieldRule(DoubleType(), nullable=True, default=1.0, min_value=1.0),
        "NAME_INCOME_TYPE": FieldRule(StringType(), nullable=False),
        "NAME_EDUCATION_TYPE": FieldRule(StringType(), nullable=False),
        "NAME_FAMILY_STATUS": FieldRule(StringType(), nullable=False),
        "NAME_HOUSING_TYPE": FieldRule(StringType(), nullable=False),
        "OCCUPATION_TYPE": FieldRule(StringType(), nullable=True),
        "ORGANIZATION_TYPE": FieldRule(StringType(), nullable=True),
        "REGION_RATING_CLIENT": FieldRule(
            IntegerType(),
            nullable=False,
            allowed_values=frozenset({"1", "2", "3"}),
        ),
        "REGION_RATING_CLIENT_W_CITY": FieldRule(
            IntegerType(),
            nullable=False,
            allowed_values=frozenset({"1", "2", "3"}),
        ),
        "DEBT_TO_INCOME": FieldRule(DoubleType(), nullable=True, min_value=0.0),
        "ANNUITY_TO_INCOME": FieldRule(DoubleType(), nullable=True, min_value=0.0),
        "LOAN_TO_VALUE": FieldRule(DoubleType(), nullable=True, min_value=0.0),
        "AGE_YEARS": FieldRule(DoubleType(), nullable=False, min_value=18.0, max_value=100.0),
        "YEARS_EMPLOYED": FieldRule(DoubleType(), nullable=True, min_value=0.0),
        "TOTAL_DPD_SOCIAL_CIRCLE": FieldRule(DoubleType(), nullable=False, min_value=0.0),
        "TOTAL_BUREAU_ENQUIRIES": FieldRule(DoubleType(), nullable=False, min_value=0.0),
    }

    def __init__(self, rules: dict[str, FieldRule] | None = None) -> None:
        self.rules: dict[str, FieldRule] = dict(rules or self.DEFAULT_RULES)

    @property
    def feature_columns(self) -> tuple[str, ...]:
        return tuple(self.rules.keys())

    def feature_fields(self) -> list[StructField]:
        return [StructField(name, rule.spark_type, nullable=True) for name, rule in self.rules.items()]

    def build_features_struct(self) -> StructType:
        return StructType(self.feature_fields())

    def build_event_envelope_schema(self) -> StructType:
        return StructType(
            [
                StructField("application_id", StringType(), nullable=True),
                StructField("event_timestamp", StringType(), nullable=True),
                StructField("input_features", self.build_features_struct(), nullable=True),
            ]
        )

    def build_spark_schema(self) -> StructType:
        return StructType(
            [StructField("application_id", StringType(), nullable=False), *self.feature_fields()]
        )

    def build_validated_event_schema(self) -> StructType:
        return StructType(
            [
                StructField("application_id", StringType(), nullable=False),
                StructField("event_timestamp", StringType(), nullable=True),
                StructField("validated_at", StringType(), nullable=True),
                *self.feature_fields(),
            ]
        )


_DEFAULT_SCHEMA = CreditSchema()

FEATURE_SCHEMA: dict[str, FieldRule] = _DEFAULT_SCHEMA.rules
ALL_FEATURE_COLUMNS: tuple[str, ...] = _DEFAULT_SCHEMA.feature_columns


def build_features_struct() -> StructType:
    return _DEFAULT_SCHEMA.build_features_struct()


def build_event_envelope_schema() -> StructType:
    return _DEFAULT_SCHEMA.build_event_envelope_schema()


def build_spark_schema() -> StructType:
    return _DEFAULT_SCHEMA.build_spark_schema()


def build_validated_event_schema() -> StructType:
    return _DEFAULT_SCHEMA.build_validated_event_schema()
