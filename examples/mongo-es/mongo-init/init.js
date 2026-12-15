// Initializes the `ecommerce` database collections and indexes for the
// Product -> Variant (via productId) -> Price (via sku) Ripple Views example.

const ecommerce = db.getSiblingDB("ecommerce");

ecommerce.createCollection("products");
ecommerce.createCollection("variants");
ecommerce.createCollection("prices");

ecommerce.products.createIndex({ projectId: 1, productId: 1 }, { unique: true });

ecommerce.variants.createIndex({ projectId: 1, variantId: 1 }, { unique: true });
ecommerce.variants.createIndex({ projectId: 1, productId: 1 });
ecommerce.variants.createIndex({ projectId: 1, sku: 1 });

ecommerce.prices.createIndex({ projectId: 1, priceId: 1 }, { unique: true });
ecommerce.prices.createIndex({ projectId: 1, sku: 1 });
