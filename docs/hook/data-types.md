# 数据类型与结构

先为业务函数选择 Python 值，再用 Hook 注解明确线上的数据类型。平台在调用边界按声明解析参数和校验返回值。

## 基础类型

| 业务数据 | Hook 注解 | Python 值 |
| --- | --- | --- |
| 文本、开关 | `String`、`Bool` | str、bool |
| 计数、标识 | `Int32`、`Int64`、`Uint32`、`Uint64` | int，注意符号和范围 |
| 小负数、固定位宽 | `Sint32`、`Sint64`、`Fixed32`、`Fixed64`、`Sfixed32`、`Sfixed64` | int，Protobuf 编码不同 |
| 浮点 | `Float`、`Double` | 有限浮点数 |
| 二进制 | `Bytes` | bytes |
| 日期与时间 | `Date`、`Datetime`、`DatetimeTz` | date、datetime |
| 列式表格 | `ArrowTable` | pyarrow.Table |

`Int` 和 `Bigint` 分别是 sint32 和 sint64 的别名。接口签名要写 `Int64` 等显式类型。原生 `int` 适合配置字段。详细上下限见 [完整类型映射](/api-docs/types)。

## 列表与嵌套对象

[main.py](../examples/rest-grpc/main.py "python")

REST 请求的第一层是参数名，数组中的每项都必须符合 `Item`。示例返回 `{"skus":["tea","cup"],"units":3}`。

```json
{
  "items": [
    {"sku": "tea", "quantity": 2},
    {"sku": "cup", "quantity": 1}
  ]
}
```

REST 用 `result` 包装业务值。gRPC 的结构化返回会把 `skus` 和 `units` 放在 response 顶层，执行信息在 `execution` 中。ProtoJSON 中的 64 位整数显示为字符串，REST JSON 用整数，Python Protobuf 客户端直接使用 int。

每个 TypedDict 都是固定字段集合。REST 拒绝缺失、多余或为 null 的字段。列表可以包含结构体，gRPC 的嵌套列表应通过中间 TypedDict 包装。避免 Optional、Union、任意 dict、dataclass 和 Pydantic 模型注解。

## 字节与时间

```python
from sc_hook import Bytes, Date, Datetime, DatetimeTz, IOType, String, hook


@hook(io_types=[IOType.Rest, IOType.Grpc])
def inspect_event(raw: Bytes, day: Date, local: Datetime, sent: DatetimeTz) -> String:
    return f"{len(raw)} {day.isoformat()} {local.hour} {sent.utcoffset()}"
```

```json
{
  "raw": "AP8=",
  "day": {"year": 2024, "month": 2, "day": 29},
  "local": 1720000000123,
  "sent": {"timestamp": 1720000000123, "offset_minutes": 480}
}
```

字节用标准 Base64 并保留填充。日期按年月日发送，时间戳按 Unix 毫秒发送。`Datetime` 对应无时区对象，网关与 Worker 应使用相同时区。`DatetimeTz` 保留固定偏移，示例为 UTC+8。需要保留地区名时另加字符串字段。

## Arrow 与 Polars

[main.py](../examples/arrow-table/main.py "python")

表内需要数值列 `value`。过滤后保留正数行和原列结构。网关使用 Arrow IPC stream，REST 额外包一层 Base64，gRPC 直接发送二进制。空表也要包含有效的 Schema。完整编解码和请求脚本见 [Arrow 示例](/api-docs/hook/examples#section-7)。

若项目已经使用 Polars，可在业务代码内转换。先把 `polars` 和 `pyarrow` 加入依赖并在运行环境锁定，接口签名继续使用 `ArrowTable`。

```python
import polars as pl
from sc_hook import ArrowTable, IOType, hook


@hook(io_types=[IOType.Rest])
def keep_positive(rows: ArrowTable) -> ArrowTable:
    frame = pl.from_arrow(rows)
    return frame.filter(pl.col("value") > 0).to_arrow()
```
