"""Entry point: python -m gemini_web2api"""
import argparse
import os

from .config import CONFIG, load_config, find_config
from .models import MODELS
from .gemini import HAS_HTTPX, start_bl_auto_update
from .server import GeminiHandler, ThreadedServer
from . import __version__


def main():
    parser = argparse.ArgumentParser(description="Gemini Web to OpenAI API")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--config", type=str, default=None)
    parser.add_argument("--cookie-file", type=str, default=None)
    parser.add_argument("--cookie-dir", type=str, default=None, help="Directory with cookie files (.txt/.json)")
    parser.add_argument("--proxy", type=str, default=None, help="HTTP proxy, e.g. http://127.0.0.1:7890")
    parser.add_argument("--version", action="version", version=f"gemini-web2api {__version__}")
    args = parser.parse_args()

    config_path = args.config or os.environ.get("GEMINI_WEB2API_CONFIG") or find_config()
    if config_path:
        load_config(config_path)

    if args.port:
        CONFIG["port"] = args.port
    if args.cookie_file:
        CONFIG["cookie_file"] = args.cookie_file
    if args.cookie_dir:
        CONFIG["cookie_dir"] = args.cookie_dir
    if args.proxy:
        CONFIG["proxy"] = args.proxy

    # Start BL auto-update background thread
    start_bl_auto_update()

    port = CONFIG["port"]
    server = ThreadedServer((CONFIG["host"], port), GeminiHandler)
    
    # Show cookie configuration
    cookie_sources = []
    if CONFIG.get("cookie_file"):
        cookie_sources.append(f"file: {CONFIG['cookie_file']}")
    if CONFIG.get("cookie_dir"):
        cookie_sources.append(f"dir: {CONFIG['cookie_dir']}")
    cookie_info = ", ".join(cookie_sources) if cookie_sources else "none (anonymous)"

    print(f"gemini-web2api v{__version__}")
    print(f"  Listening: http://0.0.0.0:{port}")
    print(f"  Base URL:  http://localhost:{port}/v1")
    print(f"  Models:    {', '.join(MODELS.keys())}")
    print(f"  Cookies:   {cookie_info}")
    print(f"  Rotation:  {CONFIG.get('cookie_rotation_strategy', 'round_robin')}")
    print(f"  BL auto-update: {'enabled' if CONFIG.get('bl_auto_update') else 'disabled'} ({CONFIG.get('bl_update_interval_sec', 3600)}s)")
    print(f"  Proxy:     {CONFIG.get('proxy') or 'system env'}")
    print(f"  Streaming: {'httpx (true streaming)' if HAS_HTTPX else 'urllib (buffered)'}")
    print(f"  Health:    /healthz, /metrics")
    print(f"  Temporary: {'yes' if CONFIG.get('temporary_chats', False) else 'no'}")
    print()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
        server.shutdown()


if __name__ == "__main__":
    main()