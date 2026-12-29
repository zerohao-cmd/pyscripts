from sc_hook import Int64, IOType, String, config, hook


@config
class Product:
    label: str = "tea"
    cents: int = 200


@config
class Delivery:
    cents: int = 50


product = Product()
delivery = Delivery()


@hook(io_types=[IOType.Rest])
def quote(quantity: Int64) -> String:
    total = product.cents * quantity + delivery.cents
    return f"{product.label} {total}"
