// SPDX-License-Identifier: GPL-3.0-or-later
// Local optional extension for the OpenFOAM 11 WindNinja 4.0.0 rough-wall function.
// This is a horizontal z0 field, not a volumetric tree canopy or a new inlet model.
#ifndef BRECK_WALL_V1_H
#define BRECK_WALL_V1_H
#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace breck_wall {
inline bool isSolver() {
    std::ifstream cmd("/proc/self/cmdline", std::ios::binary);
    std::string arg;
    while (std::getline(cmd, arg, '\0')) {
        if (arg == "incompressibleFluid") return true;
    }
    return false;
}

inline int mpi(const char* name, int serial) {
    const char* v = std::getenv(name);
    return v == nullptr ? serial : std::stoi(v);
}

class Ground {
    std::size_t cols_ = 0, rows_ = 0;
    double x0_ = 0, y0_ = 0, step_ = 0;
    std::vector<double> grid_;
    bool audited_ = false;

    static double field(std::ifstream& stream, const std::string& name) {
        std::string key;
        double val;
        if (!(stream >> key >> val) || !std::isfinite(val))
            throw std::runtime_error("Cannot read Breckenridge z0 field " + name);
        for (char& c : key) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        if (key != name) throw std::runtime_error("Expected Breckenridge z0 field " + name);
        return val;
    }

public:
    explicit Ground(const char* path) {
        if (!path || !*path) return;
        std::ifstream stream(path);
        const double columns = field(stream, "ncols");
        const double rows = field(stream, "nrows");
        x0_ = field(stream, "xllcorner");
        y0_ = field(stream, "yllcorner");
        step_ = field(stream, "cellsize");
        const double nodata = field(stream, "nodata_value");
        if (columns < 1 || columns > 4096 || columns != std::floor(columns)
            || rows < 1 || rows > 4096 || rows != std::floor(rows) || step_ <= 0)
            throw std::runtime_error("Invalid Breckenridge z0 grid geometry");
        cols_ = static_cast<std::size_t>(columns);
        rows_ = static_cast<std::size_t>(rows);
        grid_.resize(cols_*rows_);
        for (double& z : grid_) {
            if (!(stream >> z) || !std::isfinite(z) || z == nodata || z <= 0 || z > 10)
                throw std::runtime_error("Invalid Breckenridge grid roughness in metres");
        }
        std::string extra;
        if (stream >> extra) throw std::runtime_error("Extra Breckenridge grid cells");
    }
    bool enabled() const { return !grid_.empty(); }
    double at(double x, double y) const {
        const double col = std::floor((x-x0_)/step_);
        const double row = std::floor((y-y0_)/step_);
        if (!(col >= 0 && col < cols_ && row >= 0 && row < rows_))
            throw std::runtime_error("Ground face outside Breckenridge z0 grid");
        return grid_[(rows_ - 1 - static_cast<std::size_t>(row))*cols_
                     + static_cast<std::size_t>(col)];
    }

    // Called after evaluating the wall equation. Only report the momentum solve,
    // never decomposition, motion of the mesh, reconstruction, or postprocessing.
    void audit(std::size_t n, double lo, double hi, double sum) {
        if (audited_ || !enabled() || !isSolver()) return;
        const char* prefix = std::getenv("BRECK_Z0_AUDIT");
        if (!prefix || !*prefix) throw std::runtime_error("Set BRECK_Z0_AUDIT");
        const int rank = mpi("OMPI_COMM_WORLD_RANK", 0);
        const int size = mpi("OMPI_COMM_WORLD_SIZE", 1);
        const std::string path = std::string(prefix)+"."+std::to_string(rank)+".json";
        std::ofstream out(path, std::ios::trunc);
        out << std::setprecision(15) << "{\"method\":\"breck-wall-v1\",\"solver\":\"incompressibleFluid\""
            << ",\"rank\":" << rank << ",\"ranks\":" << size << ",\"faces\":" << n
            << ",\"min_z0_m\":" << (n?lo:0) << ",\"max_z0_m\":" << (n?hi:0)
            << ",\"mean_z0_m\":" << (n?sum/n:0) << "}\n";
        out.close();
        if (!out) throw std::runtime_error("Cannot write roughness audit " + path);
        audited_ = true;
    }
    bool needsStats() const { return enabled() && !audited_; }
};
}
#endif
