#!/usr/bin/env python3
import os
import click

BANLIST_PATH = os.environ.get("BANLIST_PATH", "/home/bpp/market-platform/data/banlist.txt")

os.makedirs(os.path.dirname(BANLIST_PATH), exist_ok=True)

@click.group()
def cli():
    pass

@cli.command()
@click.argument("product_id")
def ban(product_id: str):
    items = set()
    if os.path.exists(BANLIST_PATH):
        with open(BANLIST_PATH, "r", encoding="utf-8") as f:
            items = {line.strip() for line in f if line.strip()}
    items.add(product_id)
    with open(BANLIST_PATH, "w", encoding="utf-8") as f:
        for i in sorted(items):
            f.write(i + "\n")
    click.echo(f"Добавлен в бан-лист: {product_id}")

@cli.command()
@click.argument("product_id")
def unban(product_id: str):
    items = set()
    if os.path.exists(BANLIST_PATH):
        with open(BANLIST_PATH, "r", encoding="utf-8") as f:
            items = {line.strip() for line in f if line.strip()}
    if product_id in items:
        items.remove(product_id)
    with open(BANLIST_PATH, "w", encoding="utf-8") as f:
        for i in sorted(items):
            f.write(i + "\n")
    click.echo(f"Удалён из бан-листа: {product_id}")

@cli.command()
def list():
    if not os.path.exists(BANLIST_PATH):
        click.echo("Бан-лист пуст")
        return
    with open(BANLIST_PATH, "r", encoding="utf-8") as f:
        for line in f:
            click.echo(line.strip())

if __name__ == "__main__":
    cli()
