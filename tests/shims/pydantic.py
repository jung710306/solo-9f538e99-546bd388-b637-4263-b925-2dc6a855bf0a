"""最小 pydantic 垫片：仅支撑本演练控制器用到的 BaseModel/Field 语义。

仅用于离线测试环境（无 pip/网络时），不随镜像发布；生产用真正的 pydantic。
"""
from __future__ import annotations

import typing


class _FieldInfo:
    def __init__(self, default=None, description=None, default_factory=None):
        self.default = default
        self.default_factory = default_factory
        self.description = description
        # 对齐 pydantic：default=...(Ellipsis) 表示必填
        self.required = default is ...


def Field(default=_FieldInfo(..., ), **kwargs):  # noqa: N802 - 对齐 pydantic API
    return _FieldInfo(default,
                      description=kwargs.get("description"),
                      default_factory=kwargs.get("default_factory"))


def _is_basemodel_type(t) -> bool:
    return isinstance(t, type) and issubclass(t, BaseModel)


class BaseModel:
    def __init__(self, **data):
        cls = type(self)
        hints = typing.get_type_hints(cls)
        for name, ann in hints.items():
            field = getattr(cls, name, None)
            required = isinstance(field, _FieldInfo) and field.required
            default = field.default if isinstance(field, _FieldInfo) else field

            if name in data and data[name] is not None:
                value = data[name]
                value = self._convert(ann, value)
                setattr(self, name, value)
            elif not required:
                # default_factory 或可变默认值每次给独立副本
                if isinstance(field, _FieldInfo) and field.default_factory is not None:
                    setattr(self, name, field.default_factory())
                elif default is dict:
                    setattr(self, name, {})
                elif default is list:
                    setattr(self, name, [])
                else:
                    setattr(self, name, default if default is not ... else None)
            else:
                raise TypeError(f"{cls.__name__} 缺少必填字段: {name}")

    @staticmethod
    def _convert(ann, value):
        # 直接嵌套 BaseModel
        if _is_basemodel_type(ann) and isinstance(value, dict):
            return ann(**value)
        # dict[str, BaseModel] / dict[str, 基础类型]
        if typing.get_origin(ann) is dict and isinstance(value, dict):
            args = typing.get_args(ann)
            if len(args) == 2 and _is_basemodel_type(args[1]):
                val_type = args[1]
                return {k: (v if isinstance(v, val_type) else val_type(**v))
                        for k, v in value.items()}
            return dict(value)
        # list[X]
        if typing.get_origin(ann) is list and isinstance(value, list):
            args = typing.get_args(ann)
            if len(args) == 1 and _is_basemodel_type(args[0]):
                item_type = args[0]
                return [v if isinstance(v, item_type) else item_type(**v) for v in value]
            return list(value)
        return value

    def dict(self):
        out = {}
        for name in typing.get_type_hints(type(self)):
            v = getattr(self, name)
            if isinstance(v, BaseModel):
                v = v.dict()
            elif isinstance(v, dict):
                v = {k: (x.dict() if isinstance(x, BaseModel) else x) for k, x in v.items()}
            elif isinstance(v, list):
                v = [x.dict() if isinstance(x, BaseModel) else x for x in v]
            out[name] = v
        return out
