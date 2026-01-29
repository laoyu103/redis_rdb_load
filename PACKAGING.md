# 打包说明（Windows EXE）

使用 PyInstaller 将程序打包为单个 EXE。

## 安装打包工具

```bash
python -m pip install --upgrade pip
python -m pip install pyinstaller
```

## 打包

```bash
pyinstaller --noconsole --onefile --name RedisRdbImporter main.py
```

打包输出位置：`dist/RedisRdbImporter.exe`。

## 可选：设置程序图标

```bash
pyinstaller --noconsole --onefile --name RedisRdbImporter --icon path/to/icon.ico main.py
```
