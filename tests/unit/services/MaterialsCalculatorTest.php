<?php

declare(strict_types=1);

/**
 * @author Nicolas CARPi / Deltablot
 * @copyright 2026 Nicolas CARPi
 * @see https://www.elabftw.net Official website
 * @license AGPL-3.0
 * @package elabftw
 */

namespace Elabftw\Services;

use Elabftw\Exceptions\ImproperActionException;
use PHPUnit\Framework\TestCase;

final class MaterialsCalculatorTest extends TestCase
{
    private MaterialsCalculator $calc;

    protected function setUp(): void
    {
        $this->calc = new MaterialsCalculator();
    }

    public function testParseComplexAndFractionalFormulas(): void
    {
        // NMC811 cathode with decimal stoichiometry
        $nmc = $this->calc->analyzeFormula('LiNi0.8Mn0.1Co0.1O2', targetMassG: 10.0);
        // 6.94 + 0.8*58.6934 + 0.1*54.938044 + 0.1*58.933194 + 2*15.999 = 97.2798438
        $this->assertEqualsWithDelta(97.27984, $nmc['molar_mass_g_mol'], 0.001);
        $this->assertEqualsWithDelta(4.0, $nmc['total_atoms_per_fu'], 1e-6);
        $this->assertEqualsWithDelta(102.7962, $nmc['batch']['mmol'], 0.01);

        // Nested brackets & hydrate: CuSO4·5H2O
        $hydrate = $this->calc->analyzeFormula('CuSO4·5H2O');
        $this->assertEqualsWithDelta(249.681, $hydrate['molar_mass_g_mol'], 0.01);

        // Nested parentheses: Ca3(PO4)2
        $cap = $this->calc->analyzeFormula('Ca3(PO4)2');
        $this->assertEqualsWithDelta(310.1735, $cap['molar_mass_g_mol'], 0.01);

        // Square brackets + nested parens: Ba(Ti0.8Zr0.2)O3
        $bzt = $this->calc->parseFormula('Ba(Ti0.8Zr0.2)O3');
        $this->assertEqualsWithDelta(1.0, $bzt['Ba'], 1e-6);
        $this->assertEqualsWithDelta(0.8, $bzt['Ti'], 1e-6);
        $this->assertEqualsWithDelta(0.2, $bzt['Zr'], 1e-6);
        $this->assertEqualsWithDelta(3.0, $bzt['O'], 1e-6);
    }

    public function testParseFormulaRejectsUnknownElement(): void
    {
        $this->expectException(ImproperActionException::class);
        $this->calc->parseFormula('BaQxO3');
    }

    public function testPrecursorBatchCalculation(): void
    {
        // Synthesize 10 g BaTiO3 from BaCO3 (99% pure) and TiO2 (99.5% pure) with 5% Ba excess
        $batch = $this->calc->calculatePrecursorBatch('BaTiO3', 10.0, array(
            array('formula' => 'BaCO3', 'target_element' => 'Ba', 'purity_percent' => 99.0, 'excess_percent' => 5.0),
            array('formula' => 'TiO2', 'target_element' => 'Ti', 'purity_percent' => 99.5, 'excess_percent' => 0.0),
        ));

        $this->assertEqualsWithDelta(233.191, $batch['target_molar_mass_g_mol'], 0.01);
        $targetMoles = 10.0 / 233.191;
        $this->assertEqualsWithDelta($targetMoles * 1000.0, $batch['target_mmol'], 0.02);

        $baPrecursor = $batch['precursors'][0];
        $tiPrecursor = $batch['precursors'][1];
        // BaCO3 molar mass ~197.335 g/mol
        $expectedBaMass = ($targetMoles * 1.05 * 197.335) / 0.99;
        $expectedTiMass = ($targetMoles * 79.865) / 0.995;

        $this->assertEqualsWithDelta($expectedBaMass, $baPrecursor['mass_g'], 0.01);
        $this->assertEqualsWithDelta($expectedTiMass, $tiPrecursor['mass_g'], 0.01);
    }

    public function testXrdBraggAndScherrerCalculations(): void
    {
        // Si (111) peak at Cu Ka1 (1.540598 A): 2theta = 28.442 deg -> d ~ 3.1356 A
        $res = $this->calc->calculateXrd(
            twoThetaDeg: 28.442,
            anode: 'CuKa1',
            fwhmDeg: 0.25,
            shapeFactorK: 0.9,
            instrumentalFwhmDeg: 0.05,
        );

        $this->assertEqualsWithDelta(3.1356, $res['d_spacing_angstrom'], 0.002);
        $this->assertEqualsWithDelta(2.0038, $res['q_inv_angstrom'], 0.002);
        $this->assertArrayHasKey('scherrer', $res);
        // Corrected FWHM = sqrt(0.25^2 - 0.05^2) = 0.24495 deg -> D ~ 33.4 nm
        $this->assertEqualsWithDelta(0.24495, $res['scherrer']['corrected_fwhm_deg'], 0.001);
        $this->assertEqualsWithDelta(33.4, $res['scherrer']['crystallite_size_nm'], 0.3);

        // Reverse: d -> 2theta
        $rev = $this->calc->calculateXrd(dSpacingAngstrom: 3.1356, anode: 'CuKa1');
        $this->assertEqualsWithDelta(28.442, $rev['two_theta_deg'], 0.01);
    }

    public function testSpectroscopyUnitConversions(): void
    {
        // 532 nm green laser -> ~2.3305 eV, ~18797 cm-1
        $fromNm = $this->calc->convertSpectroscopyUnit(532.0, 'nm');
        $this->assertEqualsWithDelta(2.33053, $fromNm['conversions']['eV'], 0.0005);
        $this->assertEqualsWithDelta(18796.99, $fromNm['conversions']['cm-1'], 0.5);

        // 1.0 eV -> ~1239.842 nm, ~8065.54 cm-1, ~96.485 kJ/mol, ~11604.5 K
        $fromEv = $this->calc->convertSpectroscopyUnit(1.0, 'eV');
        $this->assertEqualsWithDelta(1239.842, $fromEv['conversions']['nm'], 0.01);
        $this->assertEqualsWithDelta(8065.54, $fromEv['conversions']['cm-1'], 0.2);
        $this->assertEqualsWithDelta(96.4853, $fromEv['conversions']['kJ/mol'], 0.01);
        $this->assertEqualsWithDelta(11604.52, $fromEv['conversions']['K'], 0.5);
    }
}
