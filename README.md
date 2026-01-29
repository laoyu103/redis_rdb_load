# Redis RDB 导入工具

用于将 Redis `.rdb` 文件导入到目标 Redis 实例的桌面工具。

## 功能

- 现代化界面，连接与操作分区清晰
- 支持输入 Redis 地址与可选密码
- 支持批量选择多个 `.rdb` 文件导入
- 一键清空数据库
- 右侧黑底白字实时日志
- 导入进度条可视化

## 环境要求

- Python 3.10
- 目标 Redis 可从本机访问

## 安装

```bash
python -m venv .venv
.\.venv\Scripts\activate
python -m pip install -r requirements.txt
```

## 运行

```bash
python main.py
```

## 说明

- 若出现 NumPy 1.x/2.x 二进制兼容警告，请确保安装 `numpy<2` 后重装依赖。
- 进度条会在导入前进行一次快速统计，以获取总 key 数量。
- Redis 地址支持 `127.0.0.1:6379` 或 `redis://host:6379/0`。
- 大文件导入耗时较长，可通过日志与进度条观察导入进度。
