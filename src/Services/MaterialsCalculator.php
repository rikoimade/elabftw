<?php

/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

declare(strict_types=1);

namespace Elabftw\Services;

use Elabftw\Exceptions\ImproperActionException;

use function array_key_exists;
use function array_keys;
use function asin;
use function cos;
use function count;
use function deg2rad;
use function implode;
use function is_array;
use function is_numeric;
use function is_string;
use function preg_match;
use function preg_replace;
use function preg_split;
use function rad2deg;
use function round;
use function sin;
use function sprintf;
use function sqrt;
use function str_replace;
use function strlen;
use function strtolower;
use function substr;
use function trim;
use function usort;

use const M_PI;

/**
 * Deterministic, zero-dependency scientific calculators for materials science research.
 *
 * Used by Lab Assistant LLM tool-calling, Built-in offline chat, and server-side validation
 * so chemistry/crystallography/spectroscopy calculations never rely on LLM arithmetic.
 */
final class MaterialsCalculator
{
    // Exact CODATA 2018/2022 SI defining constants
    public const float PLANCK_J_S = 6.62607015e-34;

    public const float SPEED_OF_LIGHT_M_S = 299792458.0;

    public const float ELEMENTARY_CHARGE_C = 1.602176634e-19;

    public const float AVOGADRO = 6.02214076e23;

    public const float BOLTZMANN_J_K = 1.380649e-23;

    // h * c / e in eV * nm (~1239.8419843320026)
    public const float HC_EV_NM = (self::PLANCK_J_S * self::SPEED_OF_LIGHT_M_S / self::ELEMENTARY_CHARGE_C) * 1e9;

    /**
     * Standard X-ray anode wavelengths in Angstroms.
     *
     * @var array<string, array{label: string, wavelength_angstrom: float}>
     */
    public const array XRAY_ANODES = array(
        'cuka' => array('label' => 'Cu Kα (avg)', 'wavelength_angstrom' => 1.54184),
        'cuka1' => array('label' => 'Cu Kα1', 'wavelength_angstrom' => 1.540598),
        'cuka2' => array('label' => 'Cu Kα2', 'wavelength_angstrom' => 1.544426),
        'coka' => array('label' => 'Co Kα (avg)', 'wavelength_angstrom' => 1.79026),
        'coka1' => array('label' => 'Co Kα1', 'wavelength_angstrom' => 1.788965),
        'moka' => array('label' => 'Mo Kα (avg)', 'wavelength_angstrom' => 0.71073),
        'moka1' => array('label' => 'Mo Kα1', 'wavelength_angstrom' => 0.709300),
        'crka' => array('label' => 'Cr Kα (avg)', 'wavelength_angstrom' => 2.29100),
        'feka' => array('label' => 'Fe Kα (avg)', 'wavelength_angstrom' => 1.93735),
        'agka' => array('label' => 'Ag Kα (avg)', 'wavelength_angstrom' => 0.56087),
    );

    /**
     * IUPAC standard atomic weights (g/mol) for elements Z = 1..118.
     *
     * @var array<string, array{z: int, name: string, mass: float}>
     */
    public const array ELEMENTS = array(
        'H' => array('z' => 1, 'name' => 'Hydrogen', 'mass' => 1.008),
        'He' => array('z' => 2, 'name' => 'Helium', 'mass' => 4.002602),
        'Li' => array('z' => 3, 'name' => 'Lithium', 'mass' => 6.94),
        'Be' => array('z' => 4, 'name' => 'Beryllium', 'mass' => 9.0121831),
        'B' => array('z' => 5, 'name' => 'Boron', 'mass' => 10.81),
        'C' => array('z' => 6, 'name' => 'Carbon', 'mass' => 12.011),
        'N' => array('z' => 7, 'name' => 'Nitrogen', 'mass' => 14.007),
        'O' => array('z' => 8, 'name' => 'Oxygen', 'mass' => 15.999),
        'F' => array('z' => 9, 'name' => 'Fluorine', 'mass' => 18.998403163),
        'Ne' => array('z' => 10, 'name' => 'Neon', 'mass' => 20.1797),
        'Na' => array('z' => 11, 'name' => 'Sodium', 'mass' => 22.98976928),
        'Mg' => array('z' => 12, 'name' => 'Magnesium', 'mass' => 24.305),
        'Al' => array('z' => 13, 'name' => 'Aluminum', 'mass' => 26.9815385),
        'Si' => array('z' => 14, 'name' => 'Silicon', 'mass' => 28.085),
        'P' => array('z' => 15, 'name' => 'Phosphorus', 'mass' => 30.973761998),
        'S' => array('z' => 16, 'name' => 'Sulfur', 'mass' => 32.06),
        'Cl' => array('z' => 17, 'name' => 'Chlorine', 'mass' => 35.45),
        'Ar' => array('z' => 18, 'name' => 'Argon', 'mass' => 39.948),
        'K' => array('z' => 19, 'name' => 'Potassium', 'mass' => 39.0983),
        'Ca' => array('z' => 20, 'name' => 'Calcium', 'mass' => 40.078),
        'Sc' => array('z' => 21, 'name' => 'Scandium', 'mass' => 44.955908),
        'Ti' => array('z' => 22, 'name' => 'Titanium', 'mass' => 47.867),
        'V' => array('z' => 23, 'name' => 'Vanadium', 'mass' => 50.9415),
        'Cr' => array('z' => 24, 'name' => 'Chromium', 'mass' => 51.9961),
        'Mn' => array('z' => 25, 'name' => 'Manganese', 'mass' => 54.938044),
        'Fe' => array('z' => 26, 'name' => 'Iron', 'mass' => 55.845),
        'Co' => array('z' => 27, 'name' => 'Cobalt', 'mass' => 58.933194),
        'Ni' => array('z' => 28, 'name' => 'Nickel', 'mass' => 58.6934),
        'Cu' => array('z' => 29, 'name' => 'Copper', 'mass' => 63.546),
        'Zn' => array('z' => 30, 'name' => 'Zinc', 'mass' => 65.38),
        'Ga' => array('z' => 31, 'name' => 'Gallium', 'mass' => 69.723),
        'Ge' => array('z' => 32, 'name' => 'Germanium', 'mass' => 72.630),
        'As' => array('z' => 33, 'name' => 'Arsenic', 'mass' => 74.921595),
        'Se' => array('z' => 34, 'name' => 'Selenium', 'mass' => 78.971),
        'Br' => array('z' => 35, 'name' => 'Bromine', 'mass' => 79.904),
        'Kr' => array('z' => 36, 'name' => 'Krypton', 'mass' => 83.798),
        'Rb' => array('z' => 37, 'name' => 'Rubidium', 'mass' => 85.4678),
        'Sr' => array('z' => 38, 'name' => 'Strontium', 'mass' => 87.62),
        'Y' => array('z' => 39, 'name' => 'Yttrium', 'mass' => 88.90584),
        'Zr' => array('z' => 40, 'name' => 'Zirconium', 'mass' => 91.224),
        'Nb' => array('z' => 41, 'name' => 'Niobium', 'mass' => 92.90637),
        'Mo' => array('z' => 42, 'name' => 'Molybdenum', 'mass' => 95.95),
        'Tc' => array('z' => 43, 'name' => 'Technetium', 'mass' => 98.0),
        'Ru' => array('z' => 44, 'name' => 'Ruthenium', 'mass' => 101.07),
        'Rh' => array('z' => 45, 'name' => 'Rhodium', 'mass' => 102.90550),
        'Pd' => array('z' => 46, 'name' => 'Palladium', 'mass' => 106.42),
        'Ag' => array('z' => 47, 'name' => 'Silver', 'mass' => 107.8682),
        'Cd' => array('z' => 48, 'name' => 'Cadmium', 'mass' => 112.414),
        'In' => array('z' => 49, 'name' => 'Indium', 'mass' => 114.818),
        'Sn' => array('z' => 50, 'name' => 'Tin', 'mass' => 118.710),
        'Sb' => array('z' => 51, 'name' => 'Antimony', 'mass' => 121.760),
        'Te' => array('z' => 52, 'name' => 'Tellurium', 'mass' => 127.60),
        'I' => array('z' => 53, 'name' => 'Iodine', 'mass' => 126.90447),
        'Xe' => array('z' => 54, 'name' => 'Xenon', 'mass' => 131.293),
        'Cs' => array('z' => 55, 'name' => 'Cesium', 'mass' => 132.90545196),
        'Ba' => array('z' => 56, 'name' => 'Barium', 'mass' => 137.327),
        'La' => array('z' => 57, 'name' => 'Lanthanum', 'mass' => 138.90547),
        'Ce' => array('z' => 58, 'name' => 'Cerium', 'mass' => 140.116),
        'Pr' => array('z' => 59, 'name' => 'Praseodymium', 'mass' => 140.90766),
        'Nd' => array('z' => 60, 'name' => 'Neodymium', 'mass' => 144.242),
        'Pm' => array('z' => 61, 'name' => 'Promethium', 'mass' => 145.0),
        'Sm' => array('z' => 62, 'name' => 'Samarium', 'mass' => 150.36),
        'Eu' => array('z' => 63, 'name' => 'Europium', 'mass' => 151.964),
        'Gd' => array('z' => 64, 'name' => 'Gadolinium', 'mass' => 157.25),
        'Tb' => array('z' => 65, 'name' => 'Terbium', 'mass' => 158.92535),
        'Dy' => array('z' => 66, 'name' => 'Dysprosium', 'mass' => 162.500),
        'Ho' => array('z' => 67, 'name' => 'Holmium', 'mass' => 164.93033),
        'Er' => array('z' => 68, 'name' => 'Erbium', 'mass' => 167.259),
        'Tm' => array('z' => 69, 'name' => 'Thulium', 'mass' => 168.93422),
        'Yb' => array('z' => 70, 'name' => 'Ytterbium', 'mass' => 173.045),
        'Lu' => array('z' => 71, 'name' => 'Lutetium', 'mass' => 174.9668),
        'Hf' => array('z' => 72, 'name' => 'Hafnium', 'mass' => 178.49),
        'Ta' => array('z' => 73, 'name' => 'Tantalum', 'mass' => 180.94788),
        'W' => array('z' => 74, 'name' => 'Tungsten', 'mass' => 183.84),
        'Re' => array('z' => 75, 'name' => 'Rhenium', 'mass' => 186.207),
        'Os' => array('z' => 76, 'name' => 'Osmium', 'mass' => 190.23),
        'Ir' => array('z' => 77, 'name' => 'Iridium', 'mass' => 192.217),
        'Pt' => array('z' => 78, 'name' => 'Platinum', 'mass' => 195.084),
        'Au' => array('z' => 79, 'name' => 'Gold', 'mass' => 196.966569),
        'Hg' => array('z' => 80, 'name' => 'Mercury', 'mass' => 200.592),
        'Tl' => array('z' => 81, 'name' => 'Thallium', 'mass' => 204.38),
        'Pb' => array('z' => 82, 'name' => 'Lead', 'mass' => 207.2),
        'Bi' => array('z' => 83, 'name' => 'Bismuth', 'mass' => 208.98040),
        'Po' => array('z' => 84, 'name' => 'Polonium', 'mass' => 209.0),
        'At' => array('z' => 85, 'name' => 'Astatine', 'mass' => 210.0),
        'Rn' => array('z' => 86, 'name' => 'Radon', 'mass' => 222.0),
        'Fr' => array('z' => 87, 'name' => 'Francium', 'mass' => 223.0),
        'Ra' => array('z' => 88, 'name' => 'Radium', 'mass' => 226.0),
        'Ac' => array('z' => 89, 'name' => 'Actinium', 'mass' => 227.0),
        'Th' => array('z' => 90, 'name' => 'Thorium', 'mass' => 232.0377),
        'Pa' => array('z' => 91, 'name' => 'Protactinium', 'mass' => 231.03588),
        'U' => array('z' => 92, 'name' => 'Uranium', 'mass' => 238.02891),
        'Np' => array('z' => 93, 'name' => 'Neptunium', 'mass' => 237.0),
        'Pu' => array('z' => 94, 'name' => 'Plutonium', 'mass' => 244.0),
        'Am' => array('z' => 95, 'name' => 'Americium', 'mass' => 243.0),
        'Cm' => array('z' => 96, 'name' => 'Curium', 'mass' => 247.0),
        'Bk' => array('z' => 97, 'name' => 'Berkelium', 'mass' => 247.0),
        'Cf' => array('z' => 98, 'name' => 'Californium', 'mass' => 251.0),
        'Es' => array('z' => 99, 'name' => 'Einsteinium', 'mass' => 252.0),
        'Fm' => array('z' => 100, 'name' => 'Fermium', 'mass' => 257.0),
        'Md' => array('z' => 101, 'name' => 'Mendelevium', 'mass' => 258.0),
        'No' => array('z' => 102, 'name' => 'Nobelium', 'mass' => 259.0),
        'Lr' => array('z' => 103, 'name' => 'Lawrencium', 'mass' => 266.0),
        'Rf' => array('z' => 104, 'name' => 'Rutherfordium', 'mass' => 267.0),
        'Db' => array('z' => 105, 'name' => 'Dubnium', 'mass' => 268.0),
        'Sg' => array('z' => 106, 'name' => 'Seaborgium', 'mass' => 269.0),
        'Bh' => array('z' => 107, 'name' => 'Bohrium', 'mass' => 270.0),
        'Hs' => array('z' => 108, 'name' => 'Hassium', 'mass' => 277.0),
        'Mt' => array('z' => 109, 'name' => 'Meitnerium', 'mass' => 278.0),
        'Ds' => array('z' => 110, 'name' => 'Darmstadtium', 'mass' => 281.0),
        'Rg' => array('z' => 111, 'name' => 'Roentgenium', 'mass' => 282.0),
        'Cn' => array('z' => 112, 'name' => 'Copernicium', 'mass' => 285.0),
        'Nh' => array('z' => 113, 'name' => 'Nihonium', 'mass' => 286.0),
        'Fl' => array('z' => 114, 'name' => 'Flerovium', 'mass' => 289.0),
        'Mc' => array('z' => 115, 'name' => 'Moscovium', 'mass' => 290.0),
        'Lv' => array('z' => 116, 'name' => 'Livermorium', 'mass' => 293.0),
        'Ts' => array('z' => 117, 'name' => 'Tennessine', 'mass' => 294.0),
        'Og' => array('z' => 118, 'name' => 'Oganesson', 'mass' => 294.0),
    );

    /**
     * Parse a chemical formula (supports nested (), [], decimal stoichiometries, and hydrate dots).
     *
     * @return array<string, float> Map of element symbol => stoichiometric count
     */
    public function parseFormula(string $rawFormula): array
    {
        $cleaned = trim(str_replace(array(' ', "\t", "\n", "\r"), '', $rawFormula));
        if ($cleaned === '') {
            throw new ImproperActionException('Chemical formula cannot be empty.');
        }
        if (strlen($cleaned) > 200) {
            throw new ImproperActionException('Chemical formula is too long.');
        }

        // Normalize hydrate/adduct separators (·, •, *, ⋅) and decimal-safe dots (e.g. CuSO4.5H2O)
        $normalized = str_replace(array('·', '•', '⋅', '*'), '|', $cleaned);
        // Replace '.' only when it is NOT a decimal point between digits (e.g. ".5H2O" or "O4.H2O" -> hydrate separator)
        $normalized = (string) preg_replace('/(?<!\d)\.|(?<=[A-Za-z\)\]])\./', '|', $normalized);

        $segments = preg_split('/\|+/', $normalized);
        if (!is_array($segments) || $segments === array()) {
            throw new ImproperActionException(sprintf('Could not parse formula "%s".', $rawFormula));
        }

        $totalCounts = array();
        foreach ($segments as $segment) {
            if ($segment === '') {
                continue;
            }
            $multiplier = 1.0;
            if (preg_match('/^(\d+(?:\.\d+)?)(.+)$/', $segment, $m) === 1) {
                $multiplier = (float) $m[1];
                $segment = $m[2];
                if ($multiplier <= 0.0) {
                    throw new ImproperActionException(sprintf('Invalid multiplier in formula "%s".', $rawFormula));
                }
            }

            $pos = 0;
            $segCounts = $this->parseGroup($segment, $pos, false, $rawFormula);
            if ($pos !== strlen($segment)) {
                throw new ImproperActionException(sprintf('Unexpected token "%s" in formula "%s".', substr($segment, $pos), $rawFormula));
            }
            foreach ($segCounts as $sym => $cnt) {
                $totalCounts[$sym] = ($totalCounts[$sym] ?? 0.0) + ($cnt * $multiplier);
            }
        }

        if ($totalCounts === array()) {
            throw new ImproperActionException(sprintf('No chemical elements found in formula "%s".', $rawFormula));
        }

        return $totalCounts;
    }

    /**
     * Analyze a chemical formula: molar mass, at.%, wt.%, and optional batch mass/moles breakdown.
     *
     * @return array<string, mixed>
     */
    public function analyzeFormula(string $formula, ?float $targetMassG = null, ?float $targetMoles = null): array
    {
        $counts = $this->parseFormula($formula);

        $molarMass = 0.0;
        $totalAtoms = 0.0;
        foreach ($counts as $sym => $stoich) {
            $molarMass += self::ELEMENTS[$sym]['mass'] * $stoich;
            $totalAtoms += $stoich;
        }

        if ($molarMass <= 0.0 || $totalAtoms <= 0.0) {
            throw new ImproperActionException(sprintf('Invalid formula mass for "%s".', $formula));
        }

        $batchMoles = null;
        $batchMassG = null;
        if ($targetMassG !== null) {
            if ($targetMassG <= 0.0) {
                throw new ImproperActionException('Target mass must be positive.');
            }
            $batchMassG = $targetMassG;
            $batchMoles = $targetMassG / $molarMass;
        } elseif ($targetMoles !== null) {
            if ($targetMoles <= 0.0) {
                throw new ImproperActionException('Target moles must be positive.');
            }
            $batchMoles = $targetMoles;
            $batchMassG = $targetMoles * $molarMass;
        }

        $elements = array();
        foreach ($counts as $sym => $stoich) {
            $meta = self::ELEMENTS[$sym];
            $contribMass = $meta['mass'] * $stoich;
            $row = array(
                'symbol' => $sym,
                'name' => $meta['name'],
                'atomic_number' => $meta['z'],
                'atomic_mass_g_mol' => $meta['mass'],
                'stoichiometry' => round($stoich, 6),
                'atomic_percent' => round(($stoich / $totalAtoms) * 100.0, 4),
                'weight_percent' => round(($contribMass / $molarMass) * 100.0, 4),
                'mass_per_mol_g' => round($contribMass, 5),
            );
            if ($batchMoles !== null) {
                $row['element_moles'] = round($batchMoles * $stoich, 6);
                $row['element_mass_g'] = round($batchMoles * $contribMass, 6);
            }
            $elements[] = $row;
        }

        usort($elements, static fn(array $a, array $b): int => $b['weight_percent'] <=> $a['weight_percent']);

        $result = array(
            'formula' => trim($formula),
            'molar_mass_g_mol' => round($molarMass, 5),
            'total_atoms_per_fu' => round($totalAtoms, 6),
            'elements' => $elements,
        );

        if ($batchMassG !== null && $batchMoles !== null) {
            $result['batch'] = array(
                'mass_g' => round($batchMassG, 6),
                'mass_mg' => round($batchMassG * 1000.0, 4),
                'moles' => round($batchMoles, 6),
                'mmol' => round($batchMoles * 1000.0, 4),
            );
        }

        return $result;
    }

    /**
     * Calculate exact precursor weights for a target solid-state or solution synthesis batch.
     *
     * @param list<array<string, mixed>> $precursors Each item: {formula: string, target_element: string, purity_percent?: float, excess_percent?: float}
     * @return array<string, mixed>
     */
    public function calculatePrecursorBatch(string $targetFormula, float $targetMassG, array $precursors): array
    {
        if ($targetMassG <= 0.0) {
            throw new ImproperActionException('target_mass_g must be positive.');
        }
        if ($precursors === array()) {
            throw new ImproperActionException('At least one precursor is required.');
        }

        $targetAnalysis = $this->analyzeFormula($targetFormula, targetMassG: $targetMassG);
        $targetCounts = $this->parseFormula($targetFormula);
        $targetMoles = $targetMassG / (float) $targetAnalysis['molar_mass_g_mol'];

        $rows = array();
        $totalPrecursorMassG = 0.0;

        foreach ($precursors as $idx => $item) {
            if (!is_array($item)) {
                throw new ImproperActionException(sprintf('Precursor at index %d must be an object.', $idx));
            }
            $pFormula = is_string($item['formula'] ?? null) ? trim($item['formula']) : '';
            $targetElement = is_string($item['target_element'] ?? null) ? trim($item['target_element']) : '';
            $purity = is_numeric($item['purity_percent'] ?? null) ? (float) $item['purity_percent'] : 100.0;
            $excess = is_numeric($item['excess_percent'] ?? null) ? (float) $item['excess_percent'] : 0.0;

            if ($pFormula === '' || $targetElement === '') {
                throw new ImproperActionException(sprintf('Precursor at index %d requires "formula" and "target_element".', $idx));
            }
            if ($purity <= 0.0 || $purity > 100.0) {
                throw new ImproperActionException(sprintf('Precursor "%s" purity_percent must be in (0, 100].', $pFormula));
            }
            if ($excess < -99.0 || $excess > 500.0) {
                throw new ImproperActionException(sprintf('Precursor "%s" excess_percent out of range.', $pFormula));
            }

            if (!array_key_exists($targetElement, $targetCounts)) {
                throw new ImproperActionException(
                    sprintf('Target element "%s" is not present in target formula "%s".', $targetElement, $targetFormula),
                );
            }

            $pCounts = $this->parseFormula($pFormula);
            if (!array_key_exists($targetElement, $pCounts) || $pCounts[$targetElement] <= 0.0) {
                throw new ImproperActionException(
                    sprintf('Precursor "%s" does not contain element "%s".', $pFormula, $targetElement),
                );
            }

            $pAnalysis = $this->analyzeFormula($pFormula);
            $pMolarMass = (float) $pAnalysis['molar_mass_g_mol'];

            // Stoichiometric moles of precursor needed to supply targetCounts[targetElement]
            $stoichFactor = $targetCounts[$targetElement] / $pCounts[$targetElement];
            $idealMoles = $targetMoles * $stoichFactor;
            $effectiveMoles = $idealMoles * (1.0 + ($excess / 100.0));
            $pureMassG = $effectiveMoles * $pMolarMass;
            $weighMassG = $pureMassG / ($purity / 100.0);
            $totalPrecursorMassG += $weighMassG;

            $rows[] = array(
                'formula' => $pFormula,
                'target_element' => $targetElement,
                'molar_mass_g_mol' => $pMolarMass,
                'stoich_ratio_to_target' => round($stoichFactor, 6),
                'purity_percent' => round($purity, 3),
                'excess_percent' => round($excess, 3),
                'moles' => round($effectiveMoles, 6),
                'mmol' => round($effectiveMoles * 1000.0, 4),
                'mass_g' => round($weighMassG, 5),
                'mass_mg' => round($weighMassG * 1000.0, 3),
            );
        }

        return array(
            'target_formula' => trim($targetFormula),
            'target_molar_mass_g_mol' => $targetAnalysis['molar_mass_g_mol'],
            'target_mass_g' => round($targetMassG, 5),
            'target_moles' => round($targetMoles, 6),
            'target_mmol' => round($targetMoles * 1000.0, 4),
            'precursors' => $rows,
            'total_precursor_mass_g' => round($totalPrecursorMassG, 5),
        );
    }

    /**
     * Bragg's Law (n*lambda = 2*d*sin(theta)) and optional Scherrer crystallite size calculator.
     *
     * @return array<string, mixed>
     */
    public function calculateXrd(
        ?float $twoThetaDeg = null,
        ?float $dSpacingAngstrom = null,
        string $anode = 'CuKa',
        ?float $wavelengthAngstrom = null,
        int $order = 1,
        ?float $fwhmDeg = null,
        float $shapeFactorK = 0.9,
        float $instrumentalFwhmDeg = 0.0,
    ): array {
        if ($order < 1 || $order > 20) {
            throw new ImproperActionException('Diffraction order n must be between 1 and 20.');
        }

        $anodeInfo = $this->resolveXrayWavelength($anode, $wavelengthAngstrom);
        $lambda = $anodeInfo['wavelength_angstrom'];

        if ($twoThetaDeg === null && $dSpacingAngstrom === null) {
            throw new ImproperActionException('Provide either two_theta_deg or d_spacing_angstrom.');
        }

        if ($twoThetaDeg !== null) {
            if ($twoThetaDeg <= 0.0 || $twoThetaDeg >= 180.0) {
                throw new ImproperActionException('two_theta_deg must be strictly between 0 and 180 degrees.');
            }
            $thetaDeg = $twoThetaDeg / 2.0;
            $sinTheta = sin(deg2rad($thetaDeg));
            $d = ((float) $order * $lambda) / (2.0 * $sinTheta);
        } else {
            if ($dSpacingAngstrom <= 0.0) {
                throw new ImproperActionException('d_spacing_angstrom must be positive.');
            }
            $d = $dSpacingAngstrom;
            $sinTheta = ((float) $order * $lambda) / (2.0 * $d);
            if ($sinTheta > 1.0) {
                throw new ImproperActionException(
                    sprintf(
                        'No Bragg reflection exists for d = %.4f Å at λ = %.5f Å (n=%d): sin(θ) = %.4f > 1.',
                        $d,
                        $lambda,
                        $order,
                        $sinTheta,
                    ),
                );
            }
            $thetaDeg = rad2deg(asin($sinTheta));
            $twoThetaDeg = $thetaDeg * 2.0;
        }

        $qInvA = (2.0 * M_PI) / $d;
        $sinThetaOverLambda = $sinTheta / $lambda;

        $result = array(
            'source' => $anodeInfo['label'],
            'wavelength_angstrom' => round($lambda, 6),
            'order_n' => $order,
            'two_theta_deg' => round($twoThetaDeg, 5),
            'theta_deg' => round($thetaDeg, 5),
            'd_spacing_angstrom' => round($d, 5),
            'd_spacing_nm' => round($d / 10.0, 6),
            'q_inv_angstrom' => round($qInvA, 5),
            'sin_theta_over_lambda_inv_angstrom' => round($sinThetaOverLambda, 5),
        );

        if ($fwhmDeg !== null) {
            if ($fwhmDeg <= 0.0) {
                throw new ImproperActionException('fwhm_deg must be positive.');
            }
            if ($shapeFactorK <= 0.0 || $shapeFactorK > 2.0) {
                throw new ImproperActionException('shape_factor_k must be in (0, 2].');
            }
            if ($instrumentalFwhmDeg < 0.0) {
                throw new ImproperActionException('instrumental_fwhm_deg cannot be negative.');
            }
            if ($instrumentalFwhmDeg >= $fwhmDeg) {
                throw new ImproperActionException('instrumental_fwhm_deg must be smaller than observed fwhm_deg.');
            }

            $betaDeg = $instrumentalFwhmDeg > 0.0
                ? sqrt(($fwhmDeg ** 2.0) - ($instrumentalFwhmDeg ** 2.0))
                : $fwhmDeg;
            $betaRad = deg2rad($betaDeg);
            $cosTheta = cos(deg2rad($thetaDeg));
            if ($cosTheta <= 0.0) {
                throw new ImproperActionException('Cannot compute Scherrer size at 2θ = 180°.');
            }

            $sizeAngstrom = ($shapeFactorK * $lambda) / ($betaRad * $cosTheta);
            $result['scherrer'] = array(
                'shape_factor_k' => round($shapeFactorK, 4),
                'observed_fwhm_deg' => round($fwhmDeg, 5),
                'instrumental_fwhm_deg' => round($instrumentalFwhmDeg, 5),
                'corrected_fwhm_deg' => round($betaDeg, 5),
                'crystallite_size_nm' => round($sizeAngstrom / 10.0, 3),
                'crystallite_size_angstrom' => round($sizeAngstrom, 2),
            );
        }

        return $result;
    }

    /**
     * Convert photon/spectroscopy energy & wavelength units using exact CODATA SI constants.
     *
     * Supported units: eV, nm, um, cm-1, THz, kJ/mol, K, J.
     *
     * @return array<string, mixed>
     */
    public function convertSpectroscopyUnit(float $value, string $fromUnit): array
    {
        if ($value <= 0.0) {
            throw new ImproperActionException('Value must be strictly positive.');
        }

        $norm = strtolower(trim(str_replace(array(' ', 'µ', 'μ'), array('', 'u', 'u'), $fromUnit)));

        $ev = match ($norm) {
            'ev', 'electronvolt', 'electronvolts' => $value,
            'mev' => $value * 1e-3,
            'kev' => $value * 1e3,
            'nm', 'nanometer', 'nanometers' => self::HC_EV_NM / $value,
            'um', 'micrometer', 'micrometers', 'micron', 'microns' => self::HC_EV_NM / ($value * 1000.0),
            'a', 'angstrom', 'angstroms', 'å' => self::HC_EV_NM / ($value * 0.1),
            'cm-1', 'cm^-1', '1/cm', 'wavenumber', 'wavenumbers' => ($value * 100.0 * self::PLANCK_J_S * self::SPEED_OF_LIGHT_M_S) / self::ELEMENTARY_CHARGE_C,
            'thz', 'terahertz' => ($value * 1e12 * self::PLANCK_J_S) / self::ELEMENTARY_CHARGE_C,
            'hz', 'hertz' => ($value * self::PLANCK_J_S) / self::ELEMENTARY_CHARGE_C,
            'j', 'joule', 'joules' => $value / self::ELEMENTARY_CHARGE_C,
            'kj/mol', 'kjmol-1', 'kj_mol' => ($value * 1000.0) / (self::AVOGADRO * self::ELEMENTARY_CHARGE_C),
            'k', 'kelvin' => ($value * self::BOLTZMANN_J_K) / self::ELEMENTARY_CHARGE_C,
            default => throw new ImproperActionException(
                sprintf('Unsupported unit "%s". Use one of: eV, meV, keV, nm, um, angstrom, cm-1, THz, kJ/mol, K, J.', $fromUnit),
            ),
        };

        $joules = $ev * self::ELEMENTARY_CHARGE_C;
        $nm = self::HC_EV_NM / $ev;
        $um = $nm / 1000.0;
        $angstrom = $nm * 10.0;
        $wavenumberCm1 = $ev / ((100.0 * self::PLANCK_J_S * self::SPEED_OF_LIGHT_M_S) / self::ELEMENTARY_CHARGE_C);
        $thz = ($joules / self::PLANCK_J_S) / 1e12;
        $kjPerMol = ($joules * self::AVOGADRO) / 1000.0;
        $kelvin = $joules / self::BOLTZMANN_J_K;

        return array(
            'input' => array(
                'value' => $value,
                'unit' => $fromUnit,
            ),
            'conversions' => array(
                'eV' => round($ev, 6),
                'meV' => round($ev * 1000.0, 4),
                'nm' => round($nm, 4),
                'um' => round($um, 6),
                'angstrom' => round($angstrom, 4),
                'cm-1' => round($wavenumberCm1, 4),
                'THz' => round($thz, 5),
                'kJ/mol' => round($kjPerMol, 4),
                'K' => round($kelvin, 2),
                'J' => $joules,
            ),
        );
    }

    /**
     * @return array{label: string, wavelength_angstrom: float}
     */
    private function resolveXrayWavelength(string $anode, ?float $wavelengthAngstrom): array
    {
        if ($wavelengthAngstrom !== null) {
            if ($wavelengthAngstrom <= 0.0) {
                throw new ImproperActionException('wavelength_angstrom must be positive.');
            }
            return array(
                'label' => sprintf('Custom (λ = %.5f Å)', $wavelengthAngstrom),
                'wavelength_angstrom' => $wavelengthAngstrom,
            );
        }

        $key = strtolower((string) preg_replace('/[^a-z0-9]/i', '', $anode));
        if ($key === '' || $key === 'cu') {
            $key = 'cuka';
        } elseif ($key === 'co') {
            $key = 'coka';
        } elseif ($key === 'mo') {
            $key = 'moka';
        } elseif ($key === 'cr') {
            $key = 'crka';
        } elseif ($key === 'fe') {
            $key = 'feka';
        } elseif ($key === 'ag') {
            $key = 'agka';
        }

        if (!array_key_exists($key, self::XRAY_ANODES)) {
            throw new ImproperActionException(
                sprintf('Unknown X-ray anode "%s". Supported: %s.', $anode, implode(', ', array_keys(self::XRAY_ANODES))),
            );
        }

        return self::XRAY_ANODES[$key];
    }

    /**
     * Recursive-descent chemical formula parser supporting () and [] groups and decimal subscripts.
     *
     * @return array<string, float>
     */
    private function parseGroup(string $str, int &$pos, bool $expectClose, string $rawFormula, string $closeChar = ''): array
    {
        $counts = array();
        $len = strlen($str);

        while ($pos < $len) {
            $ch = $str[$pos];

            if ($ch === '(' || $ch === '[') {
                $expected = $ch === '(' ? ')' : ']';
                $pos++;
                $sub = $this->parseGroup($str, $pos, true, $rawFormula, $expected);
                $mult = $this->readNumber($str, $pos);
                foreach ($sub as $sym => $cnt) {
                    $counts[$sym] = ($counts[$sym] ?? 0.0) + ($cnt * $mult);
                }
                continue;
            }

            if ($ch === ')' || $ch === ']') {
                if (!$expectClose || $ch !== $closeChar) {
                    throw new ImproperActionException(sprintf('Unmatched bracket "%s" in formula "%s".', $ch, $rawFormula));
                }
                $pos++;
                return $counts;
            }

            if ($ch >= 'A' && $ch <= 'Z') {
                $sym = $ch;
                $pos++;
                if ($pos < $len && $str[$pos] >= 'a' && $str[$pos] <= 'z') {
                    $sym .= $str[$pos];
                    $pos++;
                }
                if (!array_key_exists($sym, self::ELEMENTS)) {
                    throw new ImproperActionException(sprintf('Unknown element symbol "%s" in formula "%s".', $sym, $rawFormula));
                }
                $mult = $this->readNumber($str, $pos);
                $counts[$sym] = ($counts[$sym] ?? 0.0) + $mult;
                continue;
            }

            throw new ImproperActionException(sprintf('Unexpected character "%s" at position %d in formula "%s".', $ch, $pos, $rawFormula));
        }

        if ($expectClose) {
            throw new ImproperActionException(sprintf('Unclosed bracket in formula "%s".', $rawFormula));
        }

        return $counts;
    }

    private function readNumber(string $str, int &$pos): float
    {
        $len = strlen($str);
        $start = $pos;
        $hasDot = false;

        while ($pos < $len) {
            $ch = $str[$pos];
            if ($ch >= '0' && $ch <= '9') {
                $pos++;
            } elseif ($ch === '.' && !$hasDot) {
                // Only treat '.' as decimal point if followed by a digit
                if ($pos + 1 < $len && $str[$pos + 1] >= '0' && $str[$pos + 1] <= '9') {
                    $hasDot = true;
                    $pos++;
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        if ($pos === $start) {
            return 1.0;
        }

        $val = (float) substr($str, $start, $pos - $start);
        if ($val <= 0.0) {
            throw new ImproperActionException('Stoichiometric subscript must be positive.');
        }

        return $val;
    }
}
