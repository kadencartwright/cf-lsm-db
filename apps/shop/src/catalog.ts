/** The seeded catalog (fictional products). */
import type { Product } from "./domain.ts";

const p = (id: string, name: string, category: Product["category"], priceCents: number, description: string, hue: number): Product => ({
  id,
  name,
  category,
  priceCents,
  description,
  badge: name
    .split(" ")
    .map((w) => w[0])
    .join("")
    .slice(0, 2)
    .toUpperCase(),
  hue,
});

export const CATALOG: readonly Product[] = [
  p("p-kettle", "Gooseneck Kettle", "kitchen", 6400, "Pour-over control with a 1 L steel body.", 18),
  p("p-knife", "Chef Knife 8in", "kitchen", 8900, "Carbon steel, walnut handle.", 32),
  p("p-board", "End-Grain Board", "kitchen", 5200, "Maple, 40 by 30 cm, knife-friendly.", 40),
  p("p-mugs", "Stoneware Mugs (2)", "kitchen", 3400, "Speckled glaze, 350 ml each.", 200),
  p("p-lamp", "Arc Desk Lamp", "desk", 7800, "Dimmable, warm 2700 K LED.", 48),
  p("p-pad", "Wool Desk Pad", "desk", 4600, "Merino felt, 90 by 40 cm.", 220),
  p("p-pens", "Fountain Pen Set", "desk", 3900, "Two nibs, six cartridges.", 260),
  p("p-stand", "Oak Monitor Stand", "desk", 9500, "Solid oak riser with cable slot.", 30),
  p("p-tent", "Two-Person Tent", "outdoors", 21900, "1.9 kg, three-season.", 140),
  p("p-bottle", "Insulated Bottle", "outdoors", 2900, "750 ml, cold for 24 h.", 170),
  p("p-stove", "Pocket Stove", "outdoors", 4400, "Canister stove, 70 g.", 10),
  p("p-lantern", "Rechargeable Lantern", "outdoors", 3600, "USB-C, 300 lumens.", 50),
  p("p-shelf", "Wall Book Ledge", "reading", 5800, "Holds 40 paperbacks, ash wood.", 90),
  p("p-light", "Clip Reading Light", "reading", 2400, "Amber mode for night reading.", 60),
  p("p-chair", "Reading Chair Cushion", "reading", 6900, "Memory foam, linen cover.", 300),
  p("p-marks", "Leather Bookmarks (3)", "reading", 1800, "Vegetable-tanned leather.", 20),
];

export const productById = new Map(CATALOG.map((x) => [x.id, x] as const));
