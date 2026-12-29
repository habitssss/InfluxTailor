function transform(p) {
    if (p.fields.temp !== undefined) {
        if (p.fields.temp > 100) return null;
        p.fields.temp_f = Math.round((p.fields.temp * 1.8 + 32) * 10) / 10;
        delete p.fields.temp;
    }
    return p;
}
